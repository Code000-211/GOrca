package daemon

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/pi"
	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/chat"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

const (
	speechOpenAIKeyService   = auth.KeyringServicePrefix + ":speechOpenAiKey"
	speechOpenAIKeyAccount   = "default"
	antigravityChatKeyAcct   = "chat-api-key"
	providerAPIKeyAcct       = "api-key"
	providerSessionCookieAct = "session-cookie"
	orcaAccountLoginID       = "orca-account"
	vaultEnabledSettingKey   = "aiVault.searchEnabled"
	chatAuthStateSettingKey  = "chat_auth.state"
	defaultOfferTTL          = 5 * time.Minute
)

var (
	chatAuthStatesMu sync.Mutex
	chatAuthStates   = make(map[*Daemon]*chatAuthFacadeState)
)

type chatAuthPersistedState struct {
	Orca             chatAuthOrcaAccountState           `json:"orca"`
	AccountNames     map[string]string                  `json:"accountNames,omitempty"`
	ArtifactOverlays map[string]chatAuthArtifactOverlay `json:"artifactOverlays,omitempty"`
}

func deleteChatAuthState(d *Daemon) {
	chatAuthStatesMu.Lock()
	delete(chatAuthStates, d)
	chatAuthStatesMu.Unlock()
}

type chatAuthSignInFlow struct {
	ID         string    `json:"flowId"`
	Kind       string    `json:"kind"`
	Provider   string    `json:"provider,omitempty"`
	HostID     string    `json:"hostId,omitempty"`
	State      string    `json:"state"`
	AuthURL    string    `json:"authUrl"`
	Generation uint64    `json:"generation"`
	Status     string    `json:"status"` // pending, completed, cancelled
	CodeSet    bool      `json:"codeSet,omitempty"`
	CreatedAt  time.Time `json:"createdAt"`
	done       chan struct{}
}

type chatAuthArtifactOverlay struct {
	Title       string `json:"title,omitempty"`
	Filename    string `json:"filename,omitempty"`
	MimeType    string `json:"mimeType,omitempty"`
	ShareURL    string `json:"shareUrl,omitempty"`
	Revoked     bool   `json:"revoked"`
	RevokedSet  bool   `json:"revokedSet"`
	Deleted     bool   `json:"deleted"`
	UpdatedAt   string `json:"updatedAt,omitempty"`
	ContentHash string `json:"contentHash,omitempty"`
	Size        int64  `json:"size,omitempty"`
}

type chatAuthOrcaAccountState struct {
	SignedIn      bool     `json:"signedIn"`
	UserID        string   `json:"userId,omitempty"`
	Email         string   `json:"email,omitempty"`
	DisplayName   string   `json:"displayName,omitempty"`
	OrgID         string   `json:"orgId,omitempty"`
	Orgs          []string `json:"orgs,omitempty"`
	PendingFlowID string   `json:"pendingFlowId,omitempty"`
	Generation    uint64   `json:"generation"`
}

type chatAuthPairedDeviceRecord struct {
	DeviceID        string    `json:"deviceId"`
	DesktopID       string    `json:"desktopId,omitempty"`
	Name            string    `json:"name"`
	Kind            string    `json:"kind"` // desktop, mobile, delegated-mobile
	Scope           string    `json:"scope"`
	PublicKey       string    `json:"publicKey,omitempty"`
	E2EEVersion     int       `json:"e2eeVersion,omitempty"`
	DelegatedMobile bool      `json:"delegatedMobile,omitempty"`
	Revoked         bool      `json:"revoked"`
	CreatedAt       time.Time `json:"createdAt"`
	LastSeenAt      time.Time `json:"lastSeenAt"`
}

type pendingMobileOfferRecord struct {
	DeviceID       string
	TokenSHA256Hex string
	DesktopID      string
	ExpiresAt      time.Time
}

type chatAuthPairingOfferRecord struct {
	OfferID         string    `json:"offerId"`
	Code            string    `json:"code"`
	TicketHash      string    `json:"-"`
	URI             string    `json:"uri"`
	DesktopID       string    `json:"desktopId,omitempty"`
	Kind            string    `json:"kind"`
	DelegatedMobile bool      `json:"delegatedMobile,omitempty"`
	Used            bool      `json:"used"`
	ExpiresAt       time.Time `json:"expiresAt"`
	CreatedAt       time.Time `json:"createdAt"`
}

type chatAuthRelayProvisionState struct {
	Provisioned bool      `json:"provisioned"`
	HostID      string    `json:"hostId,omitempty"`
	RelayURL    string    `json:"relayUrl,omitempty"`
	UpdatedAt   time.Time `json:"updatedAt,omitempty"`
}

type chatAuthSubRecord struct {
	ID        string `json:"subscriptionId"`
	Topic     string `json:"topic"`
	Filter    string `json:"filter,omitempty"`
	CallerID  string `json:"callerId,omitempty"`
	CreatedAt int64  `json:"createdAt"`
}

// chatAuthFacadeState holds strictly leaf-locked auxiliary domain state for
// facade_chat_auth.go without altering struct Daemon.
// Lock discipline: chatAuthFacadeState.mu is a leaf lock and MUST never be
// held while calling d.mu, d.accounts, d.authManager, d.store, d.vault,
// d.journal, d.artifacts, d.wsServer, or d.events.
type chatAuthFacadeState struct {
	mu       sync.Mutex
	hydrated bool

	// nativeChat & subscriptions
	subs map[string]chatAuthSubRecord

	// aiVault
	vaultSearchEnabled    bool
	vaultSearchEnabledSet bool

	// artifacts metadata overlays (durable writes also go to d.store)
	artifactOverlays map[string]chatAuthArtifactOverlay

	// speech
	speechKeyring  auth.Keyring
	speechModels   *chat.SpeechModelCache
	speechSessions map[string]*chat.SpeechSession

	// accounts metadata (secrets stay strictly in d.accounts keyring)
	accountNames       map[string]string            // provider:id -> displayName
	accountMeta        map[string]map[string]string // provider:id -> non-secret metadata
	antigravityOrder   []string
	antigravityMode    string
	codexTargets       map[string]string
	claudeResetGrants  map[string]int
	codexResetCredits  map[string]int
	hostLaunchEnvs     map[string]map[string]string
	flows              map[string]*chatAuthSignInFlow
	terminalAccountMap map[string]string

	// orcaAccount
	orca chatAuthOrcaAccountState

	// pairing
	offers              map[string]*chatAuthPairingOfferRecord
	tickets             map[string]string // ticketHash -> offerID
	devices             map[string]*chatAuthPairedDeviceRecord
	pendingMobileTokens map[string]*pendingMobileOfferRecord // tokenSHA256Hex -> pending offer
	relayCfg            chatAuthRelayProvisionState
}

func (d *Daemon) chatAuthState() *chatAuthFacadeState {
	chatAuthStatesMu.Lock()
	st, ok := chatAuthStates[d]
	created := false
	if !ok {
		var kr auth.Keyring
		if d.cfg.UseMemoryKeyring {
			kr = auth.NewMemoryKeyring()
		} else {
			kr = auth.NewOSKeyring()
		}
		st = &chatAuthFacadeState{
			subs:               make(map[string]chatAuthSubRecord),
			vaultSearchEnabled: true,
			artifactOverlays:   make(map[string]chatAuthArtifactOverlay),
			speechKeyring:      kr,
			speechSessions:     make(map[string]*chat.SpeechSession),
			accountNames:       make(map[string]string),
			accountMeta:        make(map[string]map[string]string),
			antigravityMode:    "none",
			codexTargets:       make(map[string]string),
			claudeResetGrants:  make(map[string]int),
			codexResetCredits:  make(map[string]int),
			hostLaunchEnvs:     make(map[string]map[string]string),
			flows:              make(map[string]*chatAuthSignInFlow),
			terminalAccountMap: make(map[string]string),
			offers:              make(map[string]*chatAuthPairingOfferRecord),
			tickets:             make(map[string]string),
			devices:             make(map[string]*chatAuthPairedDeviceRecord),
			pendingMobileTokens: make(map[string]*pendingMobileOfferRecord),
		}
		chatAuthStates[d] = st
		created = true
	}
	chatAuthStatesMu.Unlock()
	if created {
		d.AddCleanup(func() { deleteChatAuthState(d) })
	}
	d.hydrateChatAuthState(st)
	return st
}

func (d *Daemon) hydrateChatAuthState(st *chatAuthFacadeState) {
	st.mu.Lock()
	already := st.hydrated
	st.mu.Unlock()
	if already {
		return
	}
	stStore := d.getStore()
	if stStore == nil {
		return
	}
	rctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	rec, ok, err := stStore.GetSetting(rctx, chatAuthStateSettingKey)
	cancel()
	if err != nil {
		return
	}
	var saved chatAuthPersistedState
	if ok && strings.TrimSpace(rec.ValueJSON) != "" {
		_ = json.Unmarshal([]byte(rec.ValueJSON), &saved)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.hydrated {
		return
	}
	st.hydrated = true
	if !st.orca.SignedIn && st.orca.Generation == 0 && st.orca.PendingFlowID == "" {
		if saved.Orca.SignedIn || saved.Orca.Generation > 0 || saved.Orca.PendingFlowID != "" || saved.Orca.OrgID != "" {
			cp := saved.Orca
			cp.Orgs = slices.Clone(saved.Orca.Orgs)
			st.orca = cp
		}
	}
	for k, v := range saved.AccountNames {
		if _, exists := st.accountNames[k]; !exists {
			st.accountNames[k] = v
		}
	}
	for k, v := range saved.ArtifactOverlays {
		if _, exists := st.artifactOverlays[k]; !exists {
			st.artifactOverlays[k] = v
		}
	}
}

func (d *Daemon) persistChatAuthState(ctx context.Context) error {
	stStore := d.getStore()
	if stStore == nil {
		return nil
	}
	st := d.chatAuthState()
	st.mu.Lock()
	snap := chatAuthPersistedState{
		Orca:             st.orca,
		AccountNames:     make(map[string]string, len(st.accountNames)),
		ArtifactOverlays: make(map[string]chatAuthArtifactOverlay, len(st.artifactOverlays)),
	}
	snap.Orca.Orgs = slices.Clone(st.orca.Orgs)
	for k, v := range st.accountNames {
		snap.AccountNames[k] = v
	}
	for k, v := range st.artifactOverlays {
		snap.ArtifactOverlays[k] = v
	}
	st.mu.Unlock()

	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return stStore.SetSetting(wctx, chatAuthStateSettingKey, string(data))
}

func (d *Daemon) getSpeechModelCache() (*chat.SpeechModelCache, error) {
	st := d.chatAuthState()
	st.mu.Lock()
	if st.speechModels != nil {
		c := st.speechModels
		st.mu.Unlock()
		return c, nil
	}
	st.mu.Unlock()

	cacheDir := filepath.Join(d.cfg.DataRoot, "speech-models")
	c, err := chat.NewSpeechModelCache(cacheDir, nil)
	if err != nil {
		return nil, err
	}
	st.mu.Lock()
	if st.speechModels == nil {
		st.speechModels = c
	} else {
		c = st.speechModels
	}
	st.mu.Unlock()
	return c, nil
}

// chatAuthSpeechKeyringLookup adapts the speech OpenAI keyring to chat.CredentialLookup.
type chatAuthSpeechKeyringLookup struct {
	kr auth.Keyring
}

func (l chatAuthSpeechKeyringLookup) GetCredential(_ auth.AccountProvider, _ string) (string, error) {
	return l.kr.Get(speechOpenAIKeyService, speechOpenAIKeyAccount)
}

func (l chatAuthSpeechKeyringLookup) SelectedAccountID(_ auth.AccountProvider) (string, error) {
	if _, err := l.kr.Get(speechOpenAIKeyService, speechOpenAIKeyAccount); err != nil {
		return "", err
	}
	return speechOpenAIKeyAccount, nil
}

func chatAuthOpaqueToken(prefix string, nBytes int) (string, error) {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding.EncodeToString(buf)
	if prefix == "" {
		return enc, nil
	}
	return prefix + enc, nil
}

func chatAuthHashTicket(ticket string) string {
	sum := sha256.Sum256([]byte(ticket))
	return hex.EncodeToString(sum[:])
}

func chatAuthCallerKey(call rpc.CallContext) string {
	if call.DeviceID != "" {
		return call.DeviceID
	}
	if call.SocketID != "" {
		return call.SocketID
	}
	return "local"
}

func chatAuthAcctMetaKey(provider auth.AccountProvider, accountID string) string {
	return string(provider) + ":" + accountID
}

func (d *Daemon) registerChatAuthSub(topic, filter string, call rpc.CallContext, explicitID string) (chatAuthSubRecord, error) {
	id := strings.TrimSpace(explicitID)
	if id == "" {
		var err error
		id, err = chatAuthOpaqueToken("sub_", 12)
		if err != nil {
			return chatAuthSubRecord{}, err
		}
	}
	rec := chatAuthSubRecord{
		ID:        id,
		Topic:     topic,
		Filter:    filter,
		CallerID:  chatAuthCallerKey(call),
		CreatedAt: time.Now().UnixMilli(),
	}
	st := d.chatAuthState()
	st.mu.Lock()
	st.subs[id] = rec
	st.mu.Unlock()
	return rec, nil
}

func (d *Daemon) removeChatAuthSub(topic, id string) bool {
	id = strings.TrimSpace(id)
	if id == "" {
		return false
	}
	st := d.chatAuthState()
	st.mu.Lock()
	defer st.mu.Unlock()
	rec, ok := st.subs[id]
	if !ok || (topic != "" && rec.Topic != topic) {
		return false
	}
	delete(st.subs, id)
	return true
}

func (d *Daemon) chatAuthPublishEvent(topic string, payload any) {
	if d.events != nil {
		d.events.Publish(topic, payload)
	}
}

func (d *Daemon) isVaultSearchEnabled(ctx context.Context) bool {
	st := d.chatAuthState()
	st.mu.Lock()
	set := st.vaultSearchEnabledSet
	enabled := st.vaultSearchEnabled
	st.mu.Unlock()
	if set {
		return enabled
	}
	if d.store != nil {
		if rec, ok, err := d.store.GetSetting(ctx, vaultEnabledSettingKey); err == nil && ok {
			var b bool
			if err := json.Unmarshal([]byte(rec.ValueJSON), &b); err == nil {
				st.mu.Lock()
				st.vaultSearchEnabled = b
				st.vaultSearchEnabledSet = true
				st.mu.Unlock()
				return b
			}
		}
	}
	return true
}

// registerChatAuthDomainFacades wires 100% of the 112 RPC methods across the
// nativeChat (3), aiVault (9), artifacts (9), speech (11), usage (1),
// accounts (57), orcaAccount (9), and pairing (13) namespaces.
func (d *Daemon) registerChatAuthDomainFacades(r *rpc.Router) {
	d.registerNativeChatFacades(r)
	d.registerAIVaultFacades(r)
	d.registerArtifactsFacades(r)
	d.registerSpeechFacades(r)
	d.registerUsageFacade(r)
	d.registerAccountsFacades(r)
	d.registerOrcaAccountFacades(r)
	d.registerPairingFacades(r)
}

// ---------------------------------------------------------------------------
// nativeChat (3)
// ---------------------------------------------------------------------------

func readPiNativeChatMessages(agent, sessionID, transcriptPath string, limit int) ([]map[string]any, bool) {
	path := strings.TrimSpace(transcriptPath)
	if path == "" && (agent == pi.MicroPiAgentID || agent == "pi") {
		files, err := pi.ListAgentTranscripts(agent)
		if err == nil {
			for _, f := range files {
				if strings.Contains(filepath.Base(f), sessionID) {
					path = f
					break
				}
			}
		}
	}
	if path == "" {
		return nil, false
	}
	tr, err := pi.ReadTranscript(path, pi.TranscriptOptions{MaxMessages: limit})
	if err != nil || tr == nil {
		return nil, false
	}
	out := make([]map[string]any, 0, len(tr.Messages))
	for i, m := range tr.Messages {
		role := m.Role
		if role != "user" && role != "assistant" && role != "tool" && role != "reasoning" && role != "system" {
			continue
		}
		if role == "system" {
			continue
		}
		id := m.ID
		if id == "" {
			id = fmt.Sprintf("pi-msg-%d", i+1)
		}
		blocks := []map[string]any{}
		if m.ToolName != "" {
			blocks = append(blocks, map[string]any{
				"type":   "tool-call",
				"name":   m.ToolName,
				"callId": m.ToolCallID,
				"input":  map[string]any{},
				"state":  "completed",
			})
		}
		if strings.TrimSpace(m.Content) != "" {
			blocks = append(blocks, map[string]any{
				"type": "text",
				"text": m.Content,
			})
		}
		if len(blocks) == 0 {
			continue
		}
		out = append(out, map[string]any{
			"id":        id,
			"role":      role,
			"source":    "transcript",
			"timestamp": m.Timestamp,
			"blocks":    blocks,
		})
	}
	return out, true
}

func (d *Daemon) registerNativeChatFacades(r *rpc.Router) {
	r.Register("nativeChat.readSession", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agent          string `json:"agent"`
			SessionID      string `json:"sessionId"`
			TranscriptPath string `json:"transcriptPath"`
			AfterSeq       uint64 `json:"afterSeq"`
			Limit          int    `json:"limit"`
			SubagentID     string `json:"subagentId"`
			MinEntryID     string `json:"minEntryId"`
			MaxEntryID     string `json:"maxEntryId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.SessionID) == "" && strings.TrimSpace(p.TranscriptPath) == "" {
			return nil, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
		}
		if p.Agent == pi.MicroPiAgentID || p.Agent == "pi" || strings.HasSuffix(strings.ToLower(p.TranscriptPath), ".jsonl") {
			if msgs, ok := readPiNativeChatMessages(p.Agent, p.SessionID, p.TranscriptPath, p.Limit); ok {
				return map[string]any{
					"type":     "snapshot",
					"messages": msgs,
					"hasMore":  false,
				}, nil
			}
		}
		sess, err := d.journal.GetSession(p.SessionID)
		if err != nil {
			return nil, err
		}
		events, err := d.journal.Events(p.SessionID, chat.EventQuery{
			AfterSeq:   p.AfterSeq,
			Limit:      p.Limit,
			SubagentID: p.SubagentID,
			MinEntryID: p.MinEntryID,
			MaxEntryID: p.MaxEntryID,
		})
		if err != nil {
			return nil, err
		}
		if d.vault != nil {
			_ = d.vault.UpsertSession(ctx, chat.VaultSessionDoc{
				SessionID:  sess.ID,
				Title:      sess.Title,
				WorktreeID: sess.WorktreeID,
				Agent:      sess.Agent,
				UpdatedAt:  sess.UpdatedAt,
			})
			for _, ev := range events {
				if ev.Kind == chat.EventMessage && strings.TrimSpace(ev.Content) != "" {
					_, _ = d.vault.IndexMessage(ctx, chat.VaultMessageDoc{
						SessionID:  sess.ID,
						Seq:        ev.Seq,
						Role:       string(ev.Role),
						Content:    ev.Content,
						WorktreeID: sess.WorktreeID,
						Agent:      sess.Agent,
						Timestamp:  ev.Timestamp,
					})
				}
			}
		}
		msgs := make([]map[string]any, 0, len(events))
		for _, ev := range events {
			msgs = append(msgs, map[string]any{
				"id":        fmt.Sprintf("ev-%d", ev.Seq),
				"role":      string(ev.Role),
				"source":    "transcript",
				"timestamp": ev.Timestamp,
				"blocks":    []map[string]any{{"type": "text", "text": ev.Content}},
			})
		}
		return map[string]any{"session": sess, "events": events, "messages": msgs, "type": "snapshot", "hasMore": false}, nil
	})

	r.Register("nativeChat.subscribe", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agent          string `json:"agent"`
			SubscriptionID string `json:"subscriptionId"`
			SessionID      string `json:"sessionId"`
			TranscriptPath string `json:"transcriptPath"`
			Limit          int    `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, err := d.registerChatAuthSub("nativeChat", p.SessionID, call, p.SubscriptionID)
		if err != nil {
			return nil, err
		}
		var msgs []map[string]any
		if p.Agent == pi.MicroPiAgentID || p.Agent == "pi" || strings.HasSuffix(strings.ToLower(p.TranscriptPath), ".jsonl") {
			if found, ok := readPiNativeChatMessages(p.Agent, p.SessionID, p.TranscriptPath, p.Limit); ok {
				msgs = found
			}
		}
		if msgs == nil {
			msgs = []map[string]any{}
		}
		if call.Emit != nil {
			call.Emit(map[string]any{
				"type":     "snapshot",
				"messages": msgs,
				"hasMore":  false,
			})
		}
		return map[string]any{
			"subscriptionId": rec.ID,
			"sessionId":      p.SessionID,
			"subscribed":     true,
			"type":           "snapshot",
			"messages":       msgs,
			"hasMore":        false,
		}, nil
	})

	r.Register("nativeChat.unsubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		removed := d.removeChatAuthSub("nativeChat", p.SubscriptionID)
		return map[string]any{"ok": true, "unsubscribed": removed}, nil
	})
}

// ---------------------------------------------------------------------------
// aiVault (9)
// ---------------------------------------------------------------------------

var validAiVaultAgents = map[string]struct{}{
	"claude":      {},
	"codebuddy":   {},
	"qoder":       {},
	"codex":       {},
	"hermes":      {},
	"pi":          {},
	"micropi":     {},
	"omp":         {},
	"prime-agent": {},
	"cursor":      {},
	"gemini":      {},
	"antigravity": {},
	"rovo":        {},
	"copilot":     {},
	"opencode":    {},
	"opencode2":   {},
	"zcode":       {},
	"grok":        {},
	"openclaw":    {},
	"devin":       {},
	"droid":       {},
	"cline":       {},
	"kimi":        {},
	"muse":        {},
	"jcode":       {},
	"kiro":        {},
	"dsh":         {},
}

func isValidAiVaultAgent(agent string) bool {
	_, ok := validAiVaultAgents[agent]
	return ok
}

type chatAuthVaultSessionSummary struct {
	SessionID  string `json:"sessionId"`
	Title      string `json:"title"`
	WorktreeID string `json:"worktreeId,omitempty"`
	Agent      string `json:"agent,omitempty"`
	UpdatedAt  string `json:"updatedAt,omitempty"`
	Source     string `json:"source"`
}

func (d *Daemon) queryVaultSessions(ctx context.Context, worktreeID, agent string, limit int) ([]chatAuthVaultSessionSummary, error) {
	byID := make(map[string]chatAuthVaultSessionSummary)
	if d.store != nil && d.store.DB() != nil {
		var clauses []string
		var args []any
		if worktreeID != "" {
			clauses = append(clauses, "worktree_id = ?")
			args = append(args, worktreeID)
		}
		if agent != "" {
			clauses = append(clauses, "agent = ?")
			args = append(args, agent)
		}
		q := "SELECT session_id, title, worktree_id, agent, updated_at FROM chat_vault_sessions"
		if len(clauses) > 0 {
			q += " WHERE " + strings.Join(clauses, " AND ")
		}
		q += " ORDER BY updated_at DESC"
		if limit > 0 {
			q += fmt.Sprintf(" LIMIT %d", limit)
		}
		rows, err := d.store.DB().QueryContext(ctx, q, args...)
		if err == nil {
			defer rows.Close()
			for rows.Next() {
				var s chatAuthVaultSessionSummary
				if scanErr := rows.Scan(&s.SessionID, &s.Title, &s.WorktreeID, &s.Agent, &s.UpdatedAt); scanErr == nil {
					s.Source = "vault"
					byID[s.SessionID] = s
				}
			}
		}
	}
	if d.journal != nil {
		for _, js := range d.journal.ListSessions() {
			if worktreeID != "" && js.WorktreeID != worktreeID {
				continue
			}
			if agent != "" && js.Agent != agent {
				continue
			}
			if _, exists := byID[js.ID]; !exists {
				byID[js.ID] = chatAuthVaultSessionSummary{
					SessionID:  js.ID,
					Title:      js.Title,
					WorktreeID: js.WorktreeID,
					Agent:      js.Agent,
					UpdatedAt:  js.UpdatedAt.UTC().Format(time.RFC3339Nano),
					Source:     "journal",
				}
			}
		}
	}
	out := make([]chatAuthVaultSessionSummary, 0, len(byID))
	for _, s := range byID {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UpdatedAt != out[j].UpdatedAt {
			return out[i].UpdatedAt > out[j].UpdatedAt
		}
		return out[i].SessionID < out[j].SessionID
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (d *Daemon) loadVaultSessionTranscript(ctx context.Context, sessionID string, maxMessages int) (chatAuthVaultSessionSummary, []map[string]any, error) {
	if maxMessages <= 0 {
		maxMessages = 50
	}
	var meta chatAuthVaultSessionSummary
	found := false
	if d.store != nil && d.store.DB() != nil {
		err := d.store.DB().QueryRowContext(ctx,
			"SELECT session_id, title, worktree_id, agent, updated_at FROM chat_vault_sessions WHERE session_id = ?",
			sessionID,
		).Scan(&meta.SessionID, &meta.Title, &meta.WorktreeID, &meta.Agent, &meta.UpdatedAt)
		if err == nil {
			meta.Source = "vault"
			found = true
		}
	}
	msgs := make([]map[string]any, 0)
	if d.store != nil && d.store.DB() != nil {
		rows, err := d.store.DB().QueryContext(ctx,
			"SELECT seq, role, content, timestamp FROM chat_vault_messages WHERE session_id = ? ORDER BY seq ASC LIMIT ?",
			sessionID, maxMessages,
		)
		if err == nil {
			defer rows.Close()
			for rows.Next() {
				var seq uint64
				var role, content, ts string
				if scanErr := rows.Scan(&seq, &role, &content, &ts); scanErr == nil {
					msgs = append(msgs, map[string]any{
						"seq":       seq,
						"role":      role,
						"content":   content,
						"timestamp": ts,
					})
				}
			}
		}
	}
	if d.journal != nil {
		if js, err := d.journal.GetSession(sessionID); err == nil {
			if !found {
				meta = chatAuthVaultSessionSummary{
					SessionID:  js.ID,
					Title:      js.Title,
					WorktreeID: js.WorktreeID,
					Agent:      js.Agent,
					UpdatedAt:  js.UpdatedAt.UTC().Format(time.RFC3339Nano),
					Source:     "journal",
				}
				found = true
			}
			if len(msgs) == 0 {
				if evs, evErr := d.journal.Events(sessionID, chat.EventQuery{Limit: maxMessages}); evErr == nil {
					for _, ev := range evs {
						msgs = append(msgs, map[string]any{
							"seq":       ev.Seq,
							"role":      string(ev.Role),
							"content":   ev.Content,
							"timestamp": ev.Timestamp.UTC().Format(time.RFC3339Nano),
						})
					}
				}
			}
		}
	}
	if !found && len(msgs) == 0 {
		return chatAuthVaultSessionSummary{}, nil, chat.ErrSessionNotFound
	}
	if meta.SessionID == "" {
		meta.SessionID = sessionID
	}
	return meta, msgs, nil
}

func chatAuthFormatHandoffPrompt(meta chatAuthVaultSessionSummary, msgs []map[string]any) string {
	var b strings.Builder
	title := meta.Title
	if title == "" {
		title = meta.SessionID
	}
	fmt.Fprintf(&b, "# Session Handoff: %s\n", title)
	if meta.Agent != "" {
		fmt.Fprintf(&b, "- Source agent: %s\n", meta.Agent)
	}
	if meta.WorktreeID != "" {
		fmt.Fprintf(&b, "- Worktree: %s\n", meta.WorktreeID)
	}
	fmt.Fprintf(&b, "- Session ID: %s\n\n", meta.SessionID)
	for _, m := range msgs {
		role, _ := m["role"].(string)
		content, _ := m["content"].(string)
		fmt.Fprintf(&b, "**%s:** %s\n\n", role, content)
	}
	return strings.TrimSpace(b.String())
}

func (d *Daemon) registerAIVaultFacades(r *rpc.Router) {
	r.Register("aiVault.searchSessions", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		if !d.isVaultSearchEnabled(ctx) {
			return map[string]any{
				"hits":     []chat.VaultSearchHit{},
				"disabled": true,
				"route":    "",
			}, nil
		}
		var req chat.VaultSearchRequest
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		// Also accept flat scope fields used by callers.
		var flat struct {
			WorktreeID string `json:"worktreeId"`
			Agent      string `json:"agent"`
			SessionID  string `json:"sessionId"`
		}
		if err := decodeParams(params, &flat); err == nil {
			if req.Scope.WorktreeID == "" {
				req.Scope.WorktreeID = flat.WorktreeID
			}
			if req.Scope.Agent == "" {
				req.Scope.Agent = flat.Agent
			}
			if req.Scope.SessionID == "" {
				req.Scope.SessionID = flat.SessionID
			}
		}
		return d.vault.Search(ctx, req)
	})

	r.Register("aiVault.searchStatus", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		enabled := d.isVaultSearchEnabled(ctx)
		var sessionCount, messageCount int64
		if d.store != nil && d.store.DB() != nil {
			_ = d.store.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM chat_vault_sessions").Scan(&sessionCount)
			_ = d.store.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM chat_vault_messages").Scan(&messageCount)
		}
		return map[string]any{
			"enabled":      enabled,
			"ready":        d.vault != nil,
			"sessionCount": sessionCount,
			"messageCount": messageCount,
		}, nil
	})

	r.Register("aiVault.setSearchEnabled", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Enabled bool `json:"enabled"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		val := "false"
		if p.Enabled {
			val = "true"
		}
		if d.store != nil {
			if err := d.store.SetSetting(ctx, vaultEnabledSettingKey, val); err != nil {
				return nil, err
			}
		}
		st := d.chatAuthState()
		st.mu.Lock()
		st.vaultSearchEnabled = p.Enabled
		st.vaultSearchEnabledSet = true
		st.mu.Unlock()
		return map[string]any{"enabled": p.Enabled, "ready": d.vault != nil}, nil
	})

	r.Register("aiVault.listSessions", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			Agent      string `json:"agent"`
			Limit      int    `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sessions, err := d.queryVaultSessions(ctx, p.WorktreeID, p.Agent, p.Limit)
		if err != nil {
			return nil, err
		}
		if sessions == nil {
			sessions = make([]chatAuthVaultSessionSummary, 0)
		}
		return map[string]any{
			"sessions":  sessions,
			"issues":    make([]map[string]any, 0),
			"scannedAt": time.Now().UTC().Format(time.RFC3339Nano),
			"count":     len(sessions),
		}, nil
	})

	r.Register("aiVault.deleteSession", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agent     string `json:"agent"`
			SessionID string `json:"sessionId"`
			FilePath  string `json:"filePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		agent := strings.TrimSpace(p.Agent)
		if agent != "" && !isValidAiVaultAgent(agent) {
			return map[string]any{
				"outcome": "rejected",
				"agent":   agent,
				"reason":  "unsupported-agent",
			}, nil
		}
		if agent == "" {
			agent = "claude"
		}
		sessionID := strings.TrimSpace(p.SessionID)
		if sessionID == "" {
			return map[string]any{
				"outcome": "rejected",
				"agent":   agent,
				"reason":  "invalid-path",
			}, nil
		}
		if d.vault == nil {
			return map[string]any{
				"outcome": "failed",
				"agent":   agent,
				"error":   "vault search unavailable",
			}, nil
		}
		foundInVault := false
		if d.store != nil && d.store.DB() != nil {
			var storedAgent string
			if err := d.store.DB().QueryRowContext(ctx,
				"SELECT agent FROM chat_vault_sessions WHERE session_id = ?", sessionID,
			).Scan(&storedAgent); err == nil {
				foundInVault = true
				if strings.TrimSpace(p.Agent) == "" && isValidAiVaultAgent(storedAgent) {
					agent = storedAgent
				}
			}
		}
		foundInJournal := false
		if d.journal != nil {
			if js, err := d.journal.GetSession(sessionID); err == nil {
				foundInJournal = true
				if strings.TrimSpace(p.Agent) == "" && !foundInVault && isValidAiVaultAgent(js.Agent) {
					agent = js.Agent
				}
			}
		}
		if !foundInVault && !foundInJournal {
			return map[string]any{
				"outcome": "rejected",
				"agent":   agent,
				"reason":  "undiscoverable-path",
			}, nil
		}
		if err := d.vault.DeleteSession(ctx, sessionID); err != nil {
			return map[string]any{
				"outcome": "failed",
				"agent":   agent,
				"error":   err.Error(),
			}, nil
		}
		if d.journal != nil {
			if err := d.journal.DeleteSession(ctx, sessionID); err != nil && !errors.Is(err, chat.ErrSessionNotFound) {
				return map[string]any{
					"outcome": "failed",
					"agent":   agent,
					"error":   err.Error(),
				}, nil
			}
		}
		return map[string]any{"outcome": "deleted"}, nil
	})

	r.Register("aiVault.resolveSessionTitles", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		type titleRequest struct {
			Agent          string `json:"agent"`
			SessionID      string `json:"sessionId"`
			TranscriptPath string `json:"transcriptPath"`
		}
		type titleEntry struct {
			Agent     string `json:"agent"`
			SessionID string `json:"sessionId"`
			Title     string `json:"title"`
			Kind      string `json:"kind"`
		}
		var p struct {
			Requests   []titleRequest `json:"requests"`
			SessionIDs []string       `json:"sessionIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		reqs := p.Requests
		if len(reqs) == 0 && len(p.SessionIDs) > 0 {
			reqs = make([]titleRequest, 0, len(p.SessionIDs))
			for _, id := range p.SessionIDs {
				reqs = append(reqs, titleRequest{SessionID: id})
			}
		}
		const maxTitleRequests = 64
		if len(reqs) > maxTitleRequests {
			reqs = reqs[:maxTitleRequests]
		}
		titles := make([]titleEntry, 0, len(reqs))
		for _, req := range reqs {
			id := strings.TrimSpace(req.SessionID)
			if id == "" {
				continue
			}
			agent := strings.TrimSpace(req.Agent)
			var title, storedAgent string
			if d.store != nil && d.store.DB() != nil {
				err := d.store.DB().QueryRowContext(ctx,
					"SELECT title, agent FROM chat_vault_sessions WHERE session_id = ?", id,
				).Scan(&title, &storedAgent)
				if err == nil && title != "" {
					if agent == "" {
						agent = storedAgent
					}
					if agent == "" {
						agent = "claude"
					}
					titles = append(titles, titleEntry{
						Agent:     agent,
						SessionID: id,
						Title:     title,
						Kind:      "named",
					})
					continue
				}
			}
			if d.journal != nil {
				if js, err := d.journal.GetSession(id); err == nil && js.Title != "" {
					if agent == "" {
						agent = js.Agent
					}
					if agent == "" {
						agent = "claude"
					}
					titles = append(titles, titleEntry{
						Agent:     agent,
						SessionID: id,
						Title:     js.Title,
						Kind:      "named",
					})
				}
			}
		}
		return map[string]any{"titles": titles}, nil
	})

	r.Register("aiVault.prepareSessionHandoff", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID   string `json:"sessionId"`
			MaxMessages int    `json:"maxMessages"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.SessionID) == "" {
			return nil, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
		}
		meta, msgs, err := d.loadVaultSessionTranscript(ctx, p.SessionID, p.MaxMessages)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"sessionId":    meta.SessionID,
			"title":        meta.Title,
			"agent":        meta.Agent,
			"worktreeId":   meta.WorktreeID,
			"messageCount": len(msgs),
			"messages":     msgs,
			"prompt":       chatAuthFormatHandoffPrompt(meta, msgs),
		}, nil
	})

	r.Register("aiVault.prepareSessionHandoffPrompt", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID   string `json:"sessionId"`
			MaxMessages int    `json:"maxMessages"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.SessionID) == "" {
			return nil, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
		}
		meta, msgs, err := d.loadVaultSessionTranscript(ctx, p.SessionID, p.MaxMessages)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"sessionId": meta.SessionID,
			"title":     meta.Title,
			"prompt":    chatAuthFormatHandoffPrompt(meta, msgs),
		}, nil
	})

	r.Register("aiVault.prepareSessionResume", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.SessionID) == "" {
			return nil, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
		}
		meta, msgs, err := d.loadVaultSessionTranscript(ctx, p.SessionID, 100)
		if err != nil {
			return nil, err
		}
		var nextSeq uint64
		if d.journal != nil {
			if js, jErr := d.journal.GetSession(p.SessionID); jErr == nil {
				nextSeq = js.NextSeq
			}
		}
		return map[string]any{
			"sessionId":    meta.SessionID,
			"title":        meta.Title,
			"agent":        meta.Agent,
			"worktreeId":   meta.WorktreeID,
			"messageCount": len(msgs),
			"nextSeq":      nextSeq,
			"found":        true,
			"source":       meta.Source,
		}, nil
	})
}

// ---------------------------------------------------------------------------
// artifacts (9)
// ---------------------------------------------------------------------------

func (d *Daemon) applyArtifactOverlay(rec chat.ArtifactShareRecord, ov chatAuthArtifactOverlay) chat.ArtifactShareRecord {
	if ov.Title != "" {
		rec.Title = ov.Title
	}
	if ov.Filename != "" {
		rec.Filename = ov.Filename
	}
	if ov.MimeType != "" {
		rec.MimeType = ov.MimeType
	}
	if ov.ShareURL != "" {
		rec.ShareURL = ov.ShareURL
	}
	if ov.RevokedSet {
		rec.Revoked = ov.Revoked
	}
	if ov.ContentHash != "" {
		rec.ContentHash = ov.ContentHash
	}
	if ov.Size > 0 {
		rec.Size = ov.Size
	}
	return rec
}

func (d *Daemon) listArtifactsWithOverlay(includeRevoked bool) []chat.ArtifactShareRecord {
	raw := d.artifacts.ListShareRecords()
	st := d.chatAuthState()
	st.mu.Lock()
	overlays := make(map[string]chatAuthArtifactOverlay, len(st.artifactOverlays))
	for k, v := range st.artifactOverlays {
		overlays[k] = v
	}
	st.mu.Unlock()

	out := make([]chat.ArtifactShareRecord, 0, len(raw))
	for _, rec := range raw {
		ov := overlays[rec.ID]
		if ov.Deleted {
			continue
		}
		rec = d.applyArtifactOverlay(rec, ov)
		if !includeRevoked && rec.Revoked {
			continue
		}
		out = append(out, rec)
	}
	return out
}

func (d *Daemon) getArtifactWithOverlay(id string) (chat.ArtifactShareRecord, error) {
	rec, err := d.artifacts.GetShareRecord(id)
	if err != nil {
		return chat.ArtifactShareRecord{}, err
	}
	st := d.chatAuthState()
	st.mu.Lock()
	ov := st.artifactOverlays[id]
	st.mu.Unlock()
	if ov.Deleted {
		return chat.ArtifactShareRecord{}, chat.ErrArtifactNotFound
	}
	return d.applyArtifactOverlay(rec, ov), nil
}

func (d *Daemon) persistArtifactOverlay(ctx context.Context, id string, ov chatAuthArtifactOverlay) error {
	if d.store != nil {
		payload, err := json.Marshal(ov)
		if err != nil {
			return err
		}
		if _, err := d.store.EnqueueMutation(ctx, contracts.Mutation{
			Key:     "artifact.overlay." + id,
			Payload: payload,
		}); err != nil {
			return err
		}
	}
	st := d.chatAuthState()
	st.mu.Lock()
	st.artifactOverlays[id] = ov
	st.mu.Unlock()
	_ = d.persistChatAuthState(ctx)
	return nil
}

func (d *Daemon) indexArtifactInVault(ctx context.Context, rec chat.ArtifactShareRecord, content []byte) {
	if d.vault == nil {
		return
	}
	if d.store != nil && d.store.NeedsReconciliation() {
		return
	}
	mime := strings.ToLower(strings.TrimSpace(rec.MimeType))
	textLike := mime == "" || strings.HasPrefix(mime, "text/") || strings.Contains(mime, "json") || strings.Contains(mime, "markdown") || strings.Contains(mime, "xml")
	body := ""
	if textLike && len(content) > 0 {
		const maxIndexedBytes = 64 << 10
		if len(content) > maxIndexedBytes {
			content = content[:maxIndexedBytes]
		}
		body = string(content)
	}
	combined := strings.TrimSpace(strings.Join([]string{rec.Title, rec.Filename, body}, "\n"))
	sessionID := "artifact:" + rec.ID
	_ = d.vault.UpsertSession(ctx, chat.VaultSessionDoc{
		SessionID: sessionID,
		Title:     chatAuthFirstNonEmpty(rec.Title, rec.Filename, rec.ID),
		Agent:     "artifact",
		UpdatedAt: time.Now().UTC(),
	})
	if combined != "" {
		_, _ = d.vault.IndexMessage(ctx, chat.VaultMessageDoc{
			SessionID: sessionID,
			Seq:       1,
			Role:      "artifact",
			Content:   combined,
			Agent:     "artifact",
			Timestamp: time.Now().UTC(),
		})
	}
}

func (d *Daemon) registerArtifactsFacades(r *rpc.Router) {
	r.Register("artifacts.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"artifacts": d.listArtifactsWithOverlay(true)}, nil
	})

	r.Register("artifacts.publish", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IntentID       string `json:"intentId"`
			IdempotencyKey string `json:"idempotencyKey"`
			Title          string `json:"title"`
			Filename       string `json:"filename"`
			MimeType       string `json:"mimeType"`
			Content        string `json:"content"`
			ContentBase64  string `json:"contentBase64"`
			TTLSeconds     int64  `json:"ttlSeconds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.IntentID == "" {
			id, err := chatAuthOpaqueToken("art-", 8)
			if err != nil {
				return nil, err
			}
			p.IntentID = id
		}
		if p.Filename == "" {
			p.Filename = "artifact.txt"
		}
		var data []byte
		if p.ContentBase64 != "" {
			var err error
			data, err = base64.StdEncoding.DecodeString(p.ContentBase64)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid contentBase64: %v", contracts.ErrInvalidParams, err)
			}
		} else {
			data = []byte(p.Content)
		}
		var ttl time.Duration
		if p.TTLSeconds > 0 {
			ttl = time.Duration(p.TTLSeconds) * time.Second
		}
		rec, err := d.artifacts.Publish(ctx, chat.PublishArtifactRequest{
			IntentID:       p.IntentID,
			IdempotencyKey: p.IdempotencyKey,
			Title:          p.Title,
			Filename:       p.Filename,
			MimeType:       p.MimeType,
			Content:        data,
			TTL:            ttl,
		})
		if err != nil {
			return nil, err
		}
		d.indexArtifactInVault(ctx, rec, data)
		return rec, nil
	})

	r.Register("artifacts.share", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			ShareURL string `json:"shareUrl"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, err := d.getArtifactWithOverlay(p.ID)
		if err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		ov := st.artifactOverlays[p.ID]
		st.mu.Unlock()

		shareURL := strings.TrimSpace(p.ShareURL)
		if shareURL == "" {
			if rec.ShareURL != "" {
				shareURL = rec.ShareURL
			} else {
				shareURL = "orca://artifact/" + url.PathEscape(rec.ID)
			}
		}
		ov.ShareURL = shareURL
		ov.Revoked = false
		ov.RevokedSet = true
		ov.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
		if err := d.persistArtifactOverlay(ctx, rec.ID, ov); err != nil {
			return nil, err
		}
		return d.applyArtifactOverlay(rec, ov), nil
	})

	r.Register("artifacts.unshare", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if _, err := d.getArtifactWithOverlay(p.ID); err != nil {
			return nil, err
		}
		if err := d.artifacts.RevokeShareRecord(ctx, p.ID); err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		ov := st.artifactOverlays[p.ID]
		st.mu.Unlock()
		ov.Revoked = true
		ov.RevokedSet = true
		ov.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
		if err := d.persistArtifactOverlay(ctx, p.ID, ov); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": p.ID, "revoked": true}, nil
	})

	r.Register("artifacts.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string  `json:"id"`
			Title    string  `json:"title"`
			Filename string  `json:"filename"`
			MimeType string  `json:"mimeType"`
			Content  *string `json:"content"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, err := d.getArtifactWithOverlay(p.ID)
		if err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		ov := st.artifactOverlays[p.ID]
		st.mu.Unlock()
		if p.Title != "" {
			ov.Title = p.Title
		}
		if p.Filename != "" {
			clean := filepath.Base(strings.TrimSpace(p.Filename))
			if clean == "" || clean == "." || clean == ".." {
				return nil, chat.ErrPathTraversal
			}
			ov.Filename = clean
		}
		if p.MimeType != "" {
			ov.MimeType = p.MimeType
		}
		if p.Content != nil {
			data := []byte(*p.Content)
			targetDir := filepath.Join(d.cfg.DataRoot, "artifacts")
			safe, safeErr := chat.ResolveSafePath(targetDir, rec.LocalPath)
			if safeErr != nil {
				return nil, safeErr
			}
			if err := os.WriteFile(safe, data, 0o600); err != nil {
				return nil, err
			}
			sum := sha256.Sum256(data)
			ov.ContentHash = hex.EncodeToString(sum[:])
			ov.Size = int64(len(data))
		}
		ov.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
		if err := d.persistArtifactOverlay(ctx, p.ID, ov); err != nil {
			return nil, err
		}
		updated := d.applyArtifactOverlay(rec, ov)
		if p.Content != nil {
			d.indexArtifactInVault(ctx, updated, []byte(*p.Content))
		}
		return updated, nil
	})

	r.Register("artifacts.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, err := d.getArtifactWithOverlay(p.ID)
		if err != nil {
			return nil, err
		}
		if err := d.artifacts.RevokeShareRecord(ctx, p.ID); err != nil && !errors.Is(err, chat.ErrArtifactNotFound) {
			return nil, err
		}
		targetDir := filepath.Join(d.cfg.DataRoot, "artifacts")
		if safe, safeErr := chat.ResolveSafePath(targetDir, rec.LocalPath); safeErr == nil {
			_ = os.Remove(safe)
		}
		st := d.chatAuthState()
		st.mu.Lock()
		ov := st.artifactOverlays[p.ID]
		st.mu.Unlock()
		ov.Deleted = true
		ov.Revoked = true
		ov.RevokedSet = true
		ov.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
		if err := d.persistArtifactOverlay(ctx, p.ID, ov); err != nil {
			return nil, err
		}
		if d.vault != nil {
			_ = d.vault.DeleteSession(ctx, "artifact:"+p.ID)
		}
		return map[string]any{"ok": true, "id": p.ID, "deleted": true}, nil
	})

	r.Register("artifacts.getPublishedLink", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, err := d.getArtifactWithOverlay(p.ID)
		if err != nil {
			return nil, err
		}
		published := !rec.Revoked && rec.ShareURL != ""
		return map[string]any{
			"id":        rec.ID,
			"title":     rec.Title,
			"filename":  rec.Filename,
			"shareUrl":  rec.ShareURL,
			"revoked":   rec.Revoked,
			"published": published,
		}, nil
	})

	r.Register("artifacts.mobileAvailability", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		active := d.listArtifactsWithOverlay(false)
		return map[string]any{
			"available":       true,
			"wsPort":          d.WSPort(),
			"relayConfigured": d.cfg.RelayBaseURL != "" && !d.cfg.DisableRelay,
			"relayConnected":  d.RelayConnected(),
			"count":           len(active),
		}, nil
	})

	r.Register("artifacts.mobileList", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"artifacts": d.listArtifactsWithOverlay(false)}, nil
	})
}

// ---------------------------------------------------------------------------
// speech (11)
// ---------------------------------------------------------------------------

func (d *Daemon) speechKeyConfigured() bool {
	st := d.chatAuthState()
	_, err := st.speechKeyring.Get(speechOpenAIKeyService, speechOpenAIKeyAccount)
	return err == nil
}

func (d *Daemon) registerSpeechFacades(r *rpc.Router) {
	r.Register("speech.dictation.setup", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		cache, err := d.getSpeechModelCache()
		if err != nil {
			return nil, err
		}
		models := cache.List()
		keyConfigured := d.speechKeyConfigured()
		localReady := false
		for _, m := range models {
			if m.Installed {
				localReady = true
				break
			}
		}
		st := d.chatAuthState()
		st.mu.Lock()
		active := len(st.speechSessions)
		st.mu.Unlock()
		return map[string]any{
			"ready":               keyConfigured || localReady,
			"openAiKeyConfigured": keyConfigured,
			"localModelReady":     localReady,
			"models":              models,
			"activeSessions":      active,
			"maxBufferBytes":      chat.MaxSpeechBufferBytes,
		}, nil
	})

	r.Register("speech.dictation.start", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			SampleRate    int    `json:"sampleRate"`
			Channels      int    `json:"channels"`
			BitsPerSample int    `json:"bitsPerSample"`
			Language      string `json:"language"`
			Model         string `json:"model"`
			BaseURL       string `json:"baseUrl"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.SessionID == "" {
			id, err := chatAuthOpaqueToken("speech_", 8)
			if err != nil {
				return nil, err
			}
			p.SessionID = id
		}
		if p.SampleRate == 0 {
			p.SampleRate = 16000
		}
		if p.Channels == 0 {
			p.Channels = 1
		}
		if p.BitsPerSample == 0 {
			p.BitsPerSample = 16
		}
		fmtSpec := chat.AudioFormat{
			SampleRate:    p.SampleRate,
			Channels:      p.Channels,
			BitsPerSample: p.BitsPerSample,
		}
		st := d.chatAuthState()
		provider := chat.NewOpenAITranscriptionClient(chat.OpenAITranscriptionConfig{
			Name:         "openai",
			BaseURL:      p.BaseURL,
			Model:        p.Model,
			AuthProvider: auth.ProviderCodexAccounts, // unused by speechKeyringLookup
			AccountID:    speechOpenAIKeyAccount,
		}, chatAuthSpeechKeyringLookup{kr: st.speechKeyring})

		sess, err := chat.NewSpeechSession(ctx, provider, fmtSpec, p.Language, nil)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		if _, exists := st.speechSessions[p.SessionID]; exists {
			st.mu.Unlock()
			sess.Cancel()
			return nil, fmt.Errorf("%w: speech session %q already active", contracts.ErrInvalidState, p.SessionID)
		}
		st.speechSessions[p.SessionID] = sess
		st.mu.Unlock()
		return map[string]any{
			"sessionId": p.SessionID,
			"state":     sess.State(),
			"format":    fmtSpec,
			"language":  p.Language,
		}, nil
	})

	r.Register("speech.dictation.chunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			PCMBase64 string `json:"pcmBase64"`
			Data      string `json:"data"`
			Chunk     string `json:"chunk"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		encoded := p.PCMBase64
		if encoded == "" {
			encoded = p.Data
		}
		if encoded == "" {
			encoded = p.Chunk
		}
		pcm, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid base64 pcm chunk: %v", contracts.ErrInvalidParams, err)
		}
		st := d.chatAuthState()
		st.mu.Lock()
		sess, ok := st.speechSessions[p.SessionID]
		st.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("%w: speech session %q not found", contracts.ErrInvalidState, p.SessionID)
		}
		if err := sess.PushPCM(pcm); err != nil {
			return nil, err
		}
		return map[string]any{
			"sessionId":     p.SessionID,
			"bufferedBytes": sess.BufferedBytes(),
			"state":         sess.State(),
		}, nil
	})

	r.Register("speech.dictation.finish", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		sess, ok := st.speechSessions[p.SessionID]
		if ok {
			delete(st.speechSessions, p.SessionID)
		}
		st.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("%w: speech session %q not found", contracts.ErrInvalidState, p.SessionID)
		}
		res, err := sess.Finish(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"sessionId":   p.SessionID,
			"state":       sess.State(),
			"text":        res.Text,
			"cleanedText": res.CleanedText,
			"language":    res.Language,
			"provider":    res.Provider,
			"model":       res.Model,
			"durationMs":  res.Duration.Milliseconds(),
		}, nil
	})

	r.Register("speech.dictation.cancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		sess, ok := st.speechSessions[p.SessionID]
		if ok {
			delete(st.speechSessions, p.SessionID)
		}
		st.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("%w: speech session %q not found", contracts.ErrInvalidState, p.SessionID)
		}
		sess.Cancel()
		return map[string]any{"ok": true, "sessionId": p.SessionID, "state": sess.State()}, nil
	})

	r.Register("speech.models.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		cache, err := d.getSpeechModelCache()
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"models":   cache.List(),
			"cacheDir": filepath.Join(d.cfg.DataRoot, "speech-models"),
		}, nil
	})

	r.Register("speech.models.download", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ModelID string `json:"modelId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		cache, err := d.getSpeechModelCache()
		if err != nil {
			return nil, err
		}
		targetPath, err := cache.ModelPath(p.ModelID)
		if err != nil {
			return nil, err
		}
		if info, statErr := os.Stat(targetPath); statErr == nil && info.Mode().IsRegular() {
			return map[string]any{
				"modelId":   p.ModelID,
				"installed": true,
				"path":      targetPath,
				"sizeBytes": info.Size(),
			}, nil
		}
		return nil, contracts.NewCodedError(
			"unavailable",
			fmt.Sprintf("speech model %q is not cached locally and network download is disabled in offline mode", p.ModelID),
			map[string]string{"modelId": p.ModelID},
			contracts.ErrUnavailable,
		)
	})

	r.Register("speech.models.delete", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ModelID string `json:"modelId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		cache, err := d.getSpeechModelCache()
		if err != nil {
			return nil, err
		}
		if err := cache.Delete(p.ModelID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "modelId": p.ModelID}, nil
	})

	r.Register("speech.openAiKey.set", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			APIKey string `json:"apiKey"`
			Key    string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := strings.TrimSpace(p.APIKey)
		if key == "" {
			key = strings.TrimSpace(p.Key)
		}
		if key == "" {
			return nil, fmt.Errorf("%w: apiKey must be non-empty", contracts.ErrInvalidParams)
		}
		st := d.chatAuthState()
		if err := st.speechKeyring.Set(speechOpenAIKeyService, speechOpenAIKeyAccount, key); err != nil {
			return nil, err
		}
		return map[string]any{"configured": true}, nil
	})

	r.Register("speech.openAiKey.clear", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st := d.chatAuthState()
		if err := st.speechKeyring.Delete(speechOpenAIKeyService, speechOpenAIKeyAccount); err != nil && !errors.Is(err, auth.ErrSecretNotFound) {
			return nil, err
		}
		return map[string]any{"configured": false}, nil
	})

	r.Register("speech.openAiKey.status", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{
			"configured": d.speechKeyConfigured(),
			"source":     "keyring",
			"model":      "whisper-1",
		}, nil
	})
}

// ---------------------------------------------------------------------------
// usage (1)
// ---------------------------------------------------------------------------

func (d *Daemon) registerUsageFacade(r *rpc.Router) {
	r.Register("usage.call", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Op           string                  `json:"op"`
			Provider     string                  `json:"provider"`
			Enabled      bool                    `json:"enabled"`
			WorktreeID   string                  `json:"worktreeId"`
			AutomationID string                  `json:"automationId"`
			Model        string                  `json:"model"`
			Limit        int                     `json:"limit"`
			Records      []chat.UsageEventRecord `json:"records"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		filter := chat.UsageFilter{
			Provider:     chat.UsageProvider(p.Provider),
			WorktreeID:   p.WorktreeID,
			AutomationID: p.AutomationID,
			Model:        p.Model,
			Limit:        p.Limit,
		}
		switch p.Op {
		case "", "summary":
			return d.usage.GetSummary(ctx, filter)
		case "snapshot":
			return d.usage.GetSnapshot(ctx, chat.UsageProvider(p.Provider))
		case "daily":
			buckets, err := d.usage.GetDaily(ctx, filter)
			if err != nil {
				return nil, err
			}
			return map[string]any{"daily": buckets}, nil
		case "breakdown":
			rows, err := d.usage.GetBreakdown(ctx, filter)
			if err != nil {
				return nil, err
			}
			return map[string]any{"breakdown": rows}, nil
		case "recentSessions", "sessions":
			rows, err := d.usage.GetRecentSessions(ctx, filter)
			if err != nil {
				return nil, err
			}
			return map[string]any{"sessions": rows}, nil
		case "scanState":
			return d.usage.GetScanState(chat.UsageProvider(p.Provider))
		case "setEnabled":
			if err := d.usage.SetEnabled(ctx, chat.UsageProvider(p.Provider), p.Enabled); err != nil {
				return nil, err
			}
			return d.usage.GetScanState(chat.UsageProvider(p.Provider))
		case "refresh":
			return d.usage.Refresh(ctx, chat.UsageProvider(p.Provider))
		case "ingest":
			added, deduped, err := d.usage.IngestRecords(ctx, chat.UsageProvider(p.Provider), p.Records)
			if err != nil {
				return nil, err
			}
			return map[string]any{"added": added, "deduped": deduped}, nil
		case "rateLimits", "rateLimits.list":
			return map[string]any{"snapshots": d.rateLimits.ListSnapshots()}, nil
		case "rateLimits.get":
			return d.rateLimits.GetSnapshot(chat.RateLimitProvider(p.Provider))
		case "rateLimits.refresh":
			return d.rateLimits.Refresh(ctx, chat.RateLimitProvider(p.Provider))
		case "rateLimits.refreshAll":
			return map[string]any{"snapshots": d.rateLimits.RefreshAll(ctx)}, nil
		case "providers":
			return map[string]any{
				"usageProviders":     chat.AllUsageProviders(),
				"rateLimitProviders": chat.AllRateLimitProviders(),
			}, nil
		default:
			return nil, fmt.Errorf("%w: unknown usage op %q", contracts.ErrInvalidParams, p.Op)
		}
	})
}

// ---------------------------------------------------------------------------
// accounts (57)
// ---------------------------------------------------------------------------

func (d *Daemon) enrichAccounts(provider auth.AccountProvider, recs []auth.AccountRecord) []auth.AccountRecord {
	st := d.chatAuthState()
	st.mu.Lock()
	defer st.mu.Unlock()
	out := make([]auth.AccountRecord, len(recs))
	copy(out, recs)
	for i := range out {
		if name, ok := st.accountNames[chatAuthAcctMetaKey(provider, out[i].ID)]; ok && name != "" {
			out[i].DisplayName = name
		}
	}
	return out
}

func (d *Daemon) renameAccount(provider auth.AccountProvider, accountID, displayName string) (auth.AccountRecord, error) {
	displayName = strings.TrimSpace(displayName)
	if accountID == "" || displayName == "" {
		return auth.AccountRecord{}, fmt.Errorf("%w: accountId and name are required", contracts.ErrInvalidParams)
	}
	recs, err := d.accounts.List(provider)
	if err != nil {
		return auth.AccountRecord{}, err
	}
	idx := slices.IndexFunc(recs, func(r auth.AccountRecord) bool { return r.ID == accountID })
	if idx < 0 {
		return auth.AccountRecord{}, auth.ErrAccountNotFound
	}
	st := d.chatAuthState()
	st.mu.Lock()
	st.accountNames[chatAuthAcctMetaKey(provider, accountID)] = displayName
	st.mu.Unlock()
	_ = d.persistChatAuthState(context.Background())
	recs[idx].DisplayName = displayName
	return recs[idx], nil
}

func (d *Daemon) addAccountWithMeta(provider auth.AccountProvider, id, displayName, email, authMethod string, meta map[string]string) (auth.AccountRecord, error) {
	if strings.TrimSpace(id) == "" {
		var err error
		id, err = chatAuthOpaqueToken("acct_", 6)
		if err != nil {
			return auth.AccountRecord{}, err
		}
	}
	rec, err := d.accounts.Add(provider, auth.AddAccountInput{
		ID:          id,
		DisplayName: displayName,
		Email:       email,
		AuthMethod:  authMethod,
	})
	if err != nil {
		return auth.AccountRecord{}, err
	}
	if len(meta) > 0 {
		st := d.chatAuthState()
		st.mu.Lock()
		cp := make(map[string]string, len(meta))
		for k, v := range meta {
			cp[k] = v
		}
		st.accountMeta[chatAuthAcctMetaKey(provider, rec.ID)] = cp
		st.mu.Unlock()
	}
	d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": provider, "action": "add", "accountId": rec.ID})
	return rec, nil
}

func (d *Daemon) startSignInFlow(ctx context.Context, kind, loginID, provider, hostID string) (*chatAuthSignInFlow, error) {
	gen, err := d.authManager.StartRefresh(ctx, loginID)
	if err != nil {
		return nil, err
	}
	flowID, err := chatAuthOpaqueToken("flow_", 8)
	if err != nil {
		d.authManager.LogoutLogin(loginID)
		return nil, err
	}
	stateNonce, err := chatAuthOpaqueToken("st_", 12)
	if err != nil {
		d.authManager.LogoutLogin(loginID)
		return nil, err
	}
	authURL := fmt.Sprintf("orca://oauth/%s?flow=%s&state=%s", url.PathEscape(kind), url.QueryEscape(flowID), url.QueryEscape(stateNonce))
	flow := &chatAuthSignInFlow{
		ID:         flowID,
		Kind:       kind,
		Provider:   provider,
		HostID:     hostID,
		State:      stateNonce,
		AuthURL:    authURL,
		Generation: gen,
		Status:     "pending",
		CreatedAt:  time.Now().UTC(),
		done:       make(chan struct{}),
	}
	st := d.chatAuthState()
	st.mu.Lock()
	st.flows[flowID] = flow
	st.mu.Unlock()
	return flow, nil
}

func (d *Daemon) completeSignInFlow(flowID, loginID, accessToken string, refreshToken *string) (*chatAuthSignInFlow, contracts.OAuthRefreshResult, error) {
	st := d.chatAuthState()
	st.mu.Lock()
	flow, ok := st.flows[flowID]
	if !ok {
		st.mu.Unlock()
		return nil, contracts.OAuthRefreshResult{}, fmt.Errorf("%w: unknown sign-in flow %q", contracts.ErrInvalidParams, flowID)
	}
	if flow.Status != "pending" {
		status := flow.Status
		st.mu.Unlock()
		return nil, contracts.OAuthRefreshResult{}, fmt.Errorf("%w: sign-in flow %q is %s", contracts.ErrInvalidState, flowID, status)
	}
	gen := flow.Generation
	st.mu.Unlock()

	res, err := d.authManager.CompleteRefresh(loginID, gen, accessToken, refreshToken)
	if err != nil {
		return nil, res, err
	}
	st.mu.Lock()
	if res.Superseded {
		flow.Status = "cancelled"
	} else {
		flow.Status = "completed"
	}
	select {
	case <-flow.done:
	default:
		close(flow.done)
	}
	cp := *flow
	st.mu.Unlock()
	return &cp, res, nil
}

func (d *Daemon) cancelSignInFlow(flowID, loginID string) error {
	st := d.chatAuthState()
	st.mu.Lock()
	flow, ok := st.flows[flowID]
	if ok && flow.Status == "pending" {
		flow.Status = "cancelled"
		select {
		case <-flow.done:
		default:
			close(flow.done)
		}
	}
	st.mu.Unlock()
	if loginID != "" {
		d.authManager.LogoutLogin(loginID)
	}
	if flowID != "" && !ok {
		return fmt.Errorf("%w: unknown sign-in flow %q", contracts.ErrInvalidParams, flowID)
	}
	return nil
}

func (d *Daemon) waitSignInFlow(ctx context.Context, flowID string, timeoutMs int) (chatAuthSignInFlow, error) {
	st := d.chatAuthState()
	st.mu.Lock()
	flow, ok := st.flows[flowID]
	if !ok {
		st.mu.Unlock()
		return chatAuthSignInFlow{}, fmt.Errorf("%w: unknown sign-in flow %q", contracts.ErrInvalidParams, flowID)
	}
	done := flow.done
	cp := *flow
	st.mu.Unlock()
	if cp.Status != "pending" {
		return cp, nil
	}
	if timeoutMs <= 0 {
		timeoutMs = 50
	}
	timer := time.NewTimer(time.Duration(timeoutMs) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-done:
	case <-ctx.Done():
		return cp, ctx.Err()
	case <-timer.C:
	}
	st.mu.Lock()
	cp = *st.flows[flowID]
	st.mu.Unlock()
	return cp, nil
}

func (d *Daemon) registerCredentialHandlers(r *rpc.Router, saveMethod, clearMethod, statusMethod string, provider auth.AccountProvider) {
	r.Register(saveMethod, func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			APIKey string `json:"apiKey"`
			Key    string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := strings.TrimSpace(p.APIKey)
		if key == "" {
			key = strings.TrimSpace(p.Key)
		}
		if key == "" {
			return nil, fmt.Errorf("%w: apiKey is required", contracts.ErrInvalidParams)
		}
		if err := d.accounts.SetCredential(provider, providerAPIKeyAcct, key); err != nil {
			return nil, err
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": provider, "action": "saveApiKey"})
		return map[string]any{"ok": true, "provider": provider, "apiKeyConfigured": true}, nil
	})
	r.Register(clearMethod, func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if err := d.accounts.DeleteCredential(provider, providerAPIKeyAcct); err != nil {
			return nil, err
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": provider, "action": "clearApiKey"})
		return map[string]any{"ok": true, "provider": provider, "apiKeyConfigured": false}, nil
	})
	r.Register(statusMethod, func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		hasKey, err := d.accounts.HasCredential(provider, providerAPIKeyAcct)
		if err != nil {
			return nil, err
		}
		ps, err := d.accounts.Status(provider)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"provider":             provider,
			"apiKeyConfigured":     hasKey,
			"credentialConfigured": ps.CredentialConfigured,
			"accountCount":         ps.AccountCount,
			"selectedAccountId":    ps.SelectedAccountID,
		}, nil
	})
}

func (d *Daemon) buildAccountsSnapshot() auth.AccountsListSnapshot {
	snap := d.accounts.AccountsSnapshot()
	st := d.chatAuthState()
	st.mu.Lock()
	applyNames := func(provider auth.AccountProvider, ps *auth.ProviderAccountsSnapshot, isData bool) {
		for i := range ps.Accounts {
			if name, ok := st.accountNames[chatAuthAcctMetaKey(provider, ps.Accounts[i].ID)]; ok && name != "" {
				ps.Accounts[i].DisplayName = name
				if isData {
					ps.Accounts[i].Label = name
				}
			}
		}
	}
	applyNames(auth.ProviderClaudeAccounts, &snap.Claude, false)
	applyNames(auth.ProviderCodexAccounts, &snap.Codex, false)
	applyNames(auth.ProviderOpenCodeGo, &snap.OpenCode, true)
	applyNames(auth.ProviderAntigravityAccounts, &snap.Antigravity, false)
	applyNames(auth.ProviderGrokAccounts, &snap.Grok, false)
	applyNames(auth.ProviderCursorAccounts, &snap.Cursor, false)
	applyNames(auth.ProviderCopilotAccounts, &snap.Copilot, false)
	applyNames(auth.ProviderMinimax, &snap.Minimax, false)
	applyNames(auth.ProviderZcodePlan, &snap.Zcode, false)
	applyNames(auth.ProviderDeepSeek, &snap.DeepSeek, false)
	st.mu.Unlock()
	return snap
}

func (d *Daemon) registerAccountsFacades(r *rpc.Router) {
	// Generic listing & summary (5)
	r.Register("accounts.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Provider          string   `json:"provider"`
			RefreshUsage      bool     `json:"refreshUsage"`
			RefreshStaleUsage bool     `json:"refreshStaleUsage"`
			RefreshProvider   string   `json:"refreshProvider"`
			DisplayedAccounts []string `json:"displayedAccounts"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Provider == "" {
			return d.buildAccountsSnapshot(), nil
		}
		prov := auth.AccountProvider(p.Provider)
		recs, err := d.accounts.List(prov)
		if err != nil {
			return nil, err
		}
		return map[string]any{"provider": p.Provider, "accounts": d.enrichAccounts(prov, recs)}, nil
	})

	r.Register("accounts.listData", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Provider string `json:"provider"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Provider != "" {
			prov := auth.AccountProvider(p.Provider)
			recs, err := d.accounts.List(prov)
			if err != nil {
				return nil, err
			}
			return map[string]any{"provider": p.Provider, "accounts": d.enrichAccounts(prov, recs)}, nil
		}
		all := make(map[auth.AccountProvider][]auth.AccountRecord, len(auth.AllAccountProviders()))
		for _, prov := range auth.AllAccountProviders() {
			recs, err := d.accounts.List(prov)
			if err == nil {
				all[prov] = d.enrichAccounts(prov, recs)
			}
		}
		return map[string]any{"providers": all}, nil
	})

	r.Register("accounts.subscribe", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
			Provider       string `json:"provider"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, err := d.registerChatAuthSub("accounts", p.Provider, call, p.SubscriptionID)
		if err != nil {
			return nil, err
		}
		snapshot := d.buildAccountsSnapshot()
		d.chatAuthPublishEvent("accounts.changed", map[string]any{
			"type":           "snapshot",
			"subscriptionId": rec.ID,
			"snapshot":       snapshot,
		})
		return map[string]any{
			"type":           "ready",
			"subscriptionId": rec.ID,
			"subscribed":     true,
			"snapshot":       snapshot,
		}, nil
	})

	r.Register("accounts.unsubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "unsubscribed": d.removeChatAuthSub("accounts", p.SubscriptionID)}, nil
	})

	r.Register("accounts.setHostLaunchEnv", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID string            `json:"hostId"`
			Env    map[string]string `json:"env"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		hostID := p.HostID
		if hostID == "" {
			hostID = d.cfg.HostID
		}
		keys := make([]string, 0, len(p.Env))
		cp := make(map[string]string, len(p.Env))
		for k, v := range p.Env {
			if strings.TrimSpace(k) == "" {
				continue
			}
			cp[k] = v
			keys = append(keys, k)
		}
		sort.Strings(keys)
		st := d.chatAuthState()
		st.mu.Lock()
		st.hostLaunchEnvs[hostID] = cp
		st.mu.Unlock()
		return map[string]any{"ok": true, "hostId": hostID, "keys": keys}, nil
	})

	// Generic Data accounts (3)
	r.Register("accounts.addDataFromHome", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Provider    string `json:"provider"`
			AccountID   string `json:"accountId"`
			ID          string `json:"id"`
			HomeDir     string `json:"homeDir"`
			DisplayName string `json:"displayName"`
			Email       string `json:"email"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		prov := auth.AccountProvider(p.Provider)
		if !auth.IsValidAccountProvider(prov) {
			return nil, auth.ErrUnknownProvider
		}
		id := p.AccountID
		if id == "" {
			id = p.ID
		}
		meta := map[string]string{}
		if p.HomeDir != "" {
			meta["homeDir"] = p.HomeDir
		}
		return d.addAccountWithMeta(prov, id, p.DisplayName, p.Email, "homeDir", meta)
	})

	r.Register("accounts.removeData", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Provider  string `json:"provider"`
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		prov := auth.AccountProvider(p.Provider)
		if err := d.accounts.Remove(prov, p.AccountID); err != nil {
			return nil, err
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": prov, "action": "remove", "accountId": p.AccountID})
		return map[string]any{"ok": true, "provider": prov, "accountId": p.AccountID}, nil
	})

	r.Register("accounts.selectData", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Provider  string `json:"provider"`
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		prov := auth.AccountProvider(p.Provider)
		if err := d.accounts.Select(prov, p.AccountID); err != nil {
			return nil, err
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": prov, "action": "select", "accountId": p.AccountID})
		return map[string]any{"ok": true, "provider": prov, "accountId": p.AccountID}, nil
	})

	// Claude accounts & sign-in (8)
	r.Register("accounts.addClaudeFromConfigDir", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID   string `json:"accountId"`
			ID          string `json:"id"`
			ConfigDir   string `json:"configDir"`
			DisplayName string `json:"displayName"`
			Email       string `json:"email"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := p.AccountID
		if id == "" {
			id = p.ID
		}
		meta := map[string]string{}
		if p.ConfigDir != "" {
			meta["configDir"] = p.ConfigDir
		}
		return d.addAccountWithMeta(auth.ProviderClaudeAccounts, id, p.DisplayName, p.Email, "configDir", meta)
	})

	r.Register("accounts.removeClaude", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.accounts.Remove(auth.ProviderClaudeAccounts, p.AccountID); err != nil {
			return nil, err
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": auth.ProviderClaudeAccounts, "action": "remove", "accountId": p.AccountID})
		return map[string]any{"ok": true, "accountId": p.AccountID}, nil
	})

	r.Register("accounts.renameClaude", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
			Name      string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.renameAccount(auth.ProviderClaudeAccounts, p.AccountID, p.Name)
	})

	r.Register("accounts.selectClaude", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.accounts.Select(auth.ProviderClaudeAccounts, p.AccountID); err != nil {
			return nil, err
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": auth.ProviderClaudeAccounts, "action": "select", "accountId": p.AccountID})
		return map[string]any{"ok": true, "accountId": p.AccountID}, nil
	})

	r.Register("accounts.beginClaudeSignIn", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		loginID := "claude:" + p.AccountID
		if p.AccountID == "" {
			loginID = "claude:default"
		}
		return d.startSignInFlow(ctx, "claude", loginID, string(auth.ProviderClaudeAccounts), d.cfg.HostID)
	})

	r.Register("accounts.finishClaudeSignIn", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FlowID       string  `json:"flowId"`
			AccountID    string  `json:"accountId"`
			DisplayName  string  `json:"displayName"`
			Email        string  `json:"email"`
			AccessToken  string  `json:"accessToken"`
			RefreshToken *string `json:"refreshToken"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		loginID := "claude:" + p.AccountID
		if p.AccountID == "" {
			loginID = "claude:default"
		}
		flow, res, err := d.completeSignInFlow(p.FlowID, loginID, p.AccessToken, p.RefreshToken)
		if err != nil {
			return nil, err
		}
		if res.Superseded {
			return map[string]any{"flowId": flow.ID, "superseded": true, "generation": res.Generation}, nil
		}
		acctID := p.AccountID
		if acctID == "" {
			acctID = "claude-oauth"
		}
		rec, addErr := d.accounts.Add(auth.ProviderClaudeAccounts, auth.AddAccountInput{
			ID:          acctID,
			DisplayName: p.DisplayName,
			Email:       p.Email,
			AuthMethod:  "oauth",
		})
		if addErr != nil && !errors.Is(addErr, auth.ErrAccountAlreadyExist) {
			return nil, addErr
		}
		if p.AccessToken != "" {
			if err := d.accounts.SetCredential(auth.ProviderClaudeAccounts, acctID, p.AccessToken); err != nil {
				return nil, err
			}
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": auth.ProviderClaudeAccounts, "action": "signIn", "accountId": acctID})
		return map[string]any{
			"flowId":     flow.ID,
			"accountId":  acctID,
			"superseded": false,
			"generation": res.Generation,
			"account":    rec,
		}, nil
	})

	r.Register("accounts.cancelClaudeSignIn", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FlowID    string `json:"flowId"`
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		loginID := "claude:" + p.AccountID
		if p.AccountID == "" {
			loginID = "claude:default"
		}
		if err := d.cancelSignInFlow(p.FlowID, loginID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "flowId": p.FlowID, "cancelled": true}, nil
	})

	r.Register("accounts.useClaudeResetGrant", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		recs, err := d.accounts.List(auth.ProviderClaudeAccounts)
		if err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(recs, func(a auth.AccountRecord) bool { return a.ID == p.AccountID }) {
			return nil, auth.ErrAccountNotFound
		}
		st := d.chatAuthState()
		st.mu.Lock()
		st.claudeResetGrants[p.AccountID]++
		count := st.claudeResetGrants[p.AccountID]
		st.mu.Unlock()
		return map[string]any{"ok": true, "accountId": p.AccountID, "usedCount": count}, nil
	})

	// Codex accounts & reset credits (6)
	r.Register("accounts.addCodexFromHome", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID   string `json:"accountId"`
			ID          string `json:"id"`
			HomeDir     string `json:"homeDir"`
			DisplayName string `json:"displayName"`
			Email       string `json:"email"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := p.AccountID
		if id == "" {
			id = p.ID
		}
		meta := map[string]string{}
		if p.HomeDir != "" {
			meta["homeDir"] = p.HomeDir
		}
		return d.addAccountWithMeta(auth.ProviderCodexAccounts, id, p.DisplayName, p.Email, "homeDir", meta)
	})

	r.Register("accounts.removeCodex", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.accounts.Remove(auth.ProviderCodexAccounts, p.AccountID); err != nil {
			return nil, err
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": auth.ProviderCodexAccounts, "action": "remove", "accountId": p.AccountID})
		return map[string]any{"ok": true, "accountId": p.AccountID}, nil
	})

	r.Register("accounts.renameCodex", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
			Name      string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.renameAccount(auth.ProviderCodexAccounts, p.AccountID, p.Name)
	})

	r.Register("accounts.selectCodex", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.accounts.Select(auth.ProviderCodexAccounts, p.AccountID); err != nil {
			return nil, err
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": auth.ProviderCodexAccounts, "action": "select", "accountId": p.AccountID})
		return map[string]any{"ok": true, "accountId": p.AccountID}, nil
	})

	r.Register("accounts.selectCodexForTarget", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TargetID  string `json:"targetId"`
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.TargetID) == "" || strings.TrimSpace(p.AccountID) == "" {
			return nil, fmt.Errorf("%w: targetId and accountId are required", contracts.ErrInvalidParams)
		}
		recs, err := d.accounts.List(auth.ProviderCodexAccounts)
		if err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(recs, func(a auth.AccountRecord) bool { return a.ID == p.AccountID }) {
			return nil, auth.ErrAccountNotFound
		}
		st := d.chatAuthState()
		st.mu.Lock()
		st.codexTargets[p.TargetID] = p.AccountID
		st.mu.Unlock()
		return map[string]any{"ok": true, "targetId": p.TargetID, "accountId": p.AccountID}, nil
	})

	r.Register("accounts.consumeCodexResetCredit", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		recs, err := d.accounts.List(auth.ProviderCodexAccounts)
		if err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(recs, func(a auth.AccountRecord) bool { return a.ID == p.AccountID }) {
			return nil, auth.ErrAccountNotFound
		}
		st := d.chatAuthState()
		st.mu.Lock()
		st.codexResetCredits[p.AccountID]++
		count := st.codexResetCredits[p.AccountID]
		st.mu.Unlock()
		return map[string]any{"ok": true, "accountId": p.AccountID, "consumedCount": count}, nil
	})

	// Host sign-in flows (4)
	r.Register("accounts.hostSignInStart", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Provider string `json:"provider"`
			HostID   string `json:"hostId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		hostID := p.HostID
		if hostID == "" {
			hostID = d.cfg.HostID
		}
		prov := p.Provider
		if prov == "" {
			prov = "host"
		}
		loginID := "host:" + hostID + ":" + prov
		return d.startSignInFlow(ctx, "host", loginID, prov, hostID)
	})

	r.Register("accounts.hostSignInSubmitCode", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FlowID       string  `json:"flowId"`
			Code         string  `json:"code"`
			AccessToken  string  `json:"accessToken"`
			RefreshToken *string `json:"refreshToken"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Code) == "" {
			return nil, fmt.Errorf("%w: code is required", contracts.ErrInvalidParams)
		}
		st := d.chatAuthState()
		st.mu.Lock()
		flow, ok := st.flows[p.FlowID]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: unknown sign-in flow %q", contracts.ErrInvalidParams, p.FlowID)
		}
		hostID, prov := flow.HostID, flow.Provider
		flow.CodeSet = true
		st.mu.Unlock()
		loginID := "host:" + hostID + ":" + prov
		token := p.AccessToken
		if token == "" {
			token = p.Code
		}
		completed, res, err := d.completeSignInFlow(p.FlowID, loginID, token, p.RefreshToken)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"flowId":     completed.ID,
			"status":     completed.Status,
			"superseded": res.Superseded,
			"generation": res.Generation,
		}, nil
	})

	r.Register("accounts.hostSignInWait", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FlowID    string `json:"flowId"`
			TimeoutMs int    `json:"timeoutMs"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.waitSignInFlow(ctx, p.FlowID, p.TimeoutMs)
	})

	r.Register("accounts.hostSignInCancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FlowID string `json:"flowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		var loginID string
		if f, ok := st.flows[p.FlowID]; ok {
			loginID = "host:" + f.HostID + ":" + f.Provider
		}
		st.mu.Unlock()
		if err := d.cancelSignInFlow(p.FlowID, loginID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "flowId": p.FlowID, "status": "cancelled"}, nil
	})

	// Antigravity accounts, chat auth & login (20)
	r.Register("accounts.antigravityList", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		recs, err := d.accounts.List(auth.ProviderAntigravityAccounts)
		if err != nil {
			return nil, err
		}
		recs = d.enrichAccounts(auth.ProviderAntigravityAccounts, recs)
		st := d.chatAuthState()
		st.mu.Lock()
		order := slices.Clone(st.antigravityOrder)
		st.mu.Unlock()
		if len(order) > 0 {
			pos := make(map[string]int, len(order))
			for i, id := range order {
				pos[id] = i
			}
			sort.SliceStable(recs, func(i, j int) bool {
				pi, oki := pos[recs[i].ID]
				pj, okj := pos[recs[j].ID]
				if oki && okj {
					return pi < pj
				}
				if oki {
					return true
				}
				if okj {
					return false
				}
				return recs[i].ID < recs[j].ID
			})
		}
		return map[string]any{"accounts": recs}, nil
	})

	r.Register("accounts.antigravityAddCurrent", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID   string `json:"accountId"`
			ID          string `json:"id"`
			DisplayName string `json:"displayName"`
			Email       string `json:"email"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := p.AccountID
		if id == "" {
			id = p.ID
		}
		return d.addAccountWithMeta(auth.ProviderAntigravityAccounts, id, p.DisplayName, p.Email, "current", nil)
	})

	r.Register("accounts.antigravityReadCurrent", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		ps, err := d.accounts.Status(auth.ProviderAntigravityAccounts)
		if err != nil {
			return nil, err
		}
		if ps.SelectedAccountID == "" {
			return map[string]any{"found": false}, nil
		}
		recs, err := d.accounts.List(auth.ProviderAntigravityAccounts)
		if err != nil {
			return nil, err
		}
		recs = d.enrichAccounts(auth.ProviderAntigravityAccounts, recs)
		for _, rec := range recs {
			if rec.ID == ps.SelectedAccountID {
				return map[string]any{"found": true, "account": rec}, nil
			}
		}
		return map[string]any{"found": false}, nil
	})

	r.Register("accounts.antigravitySelect", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.accounts.Select(auth.ProviderAntigravityAccounts, p.AccountID); err != nil {
			return nil, err
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": auth.ProviderAntigravityAccounts, "action": "select", "accountId": p.AccountID})
		return map[string]any{"ok": true, "accountId": p.AccountID}, nil
	})

	r.Register("accounts.antigravityRemove", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.accounts.Remove(auth.ProviderAntigravityAccounts, p.AccountID); err != nil {
			return nil, err
		}
		d.chatAuthPublishEvent("accounts.changed", map[string]any{"provider": auth.ProviderAntigravityAccounts, "action": "remove", "accountId": p.AccountID})
		return map[string]any{"ok": true, "accountId": p.AccountID}, nil
	})

	r.Register("accounts.antigravityRename", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
			Name      string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.renameAccount(auth.ProviderAntigravityAccounts, p.AccountID, p.Name)
	})

	r.Register("accounts.antigravityReorder", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountIDs []string `json:"accountIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		st.antigravityOrder = slices.Clone(p.AccountIDs)
		st.mu.Unlock()
		return map[string]any{"ok": true, "accountIds": slices.Clone(p.AccountIDs)}, nil
	})

	r.Register("accounts.antigravityMoveUnheldTerminals", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID string `json:"accountId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ptyIDsMu.Lock()
		ids := make([]string, 0, len(d.ptyIDs))
		for id := range d.ptyIDs {
			ids = append(ids, id)
		}
		d.ptyIDsMu.Unlock()
		sort.Strings(ids)
		moved := make([]string, 0, len(ids))
		st := d.chatAuthState()
		st.mu.Lock()
		for _, id := range ids {
			if st.terminalAccountMap[id] != p.AccountID {
				st.terminalAccountMap[id] = p.AccountID
				moved = append(moved, id)
			}
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "accountId": p.AccountID, "moved": moved}, nil
	})

	r.Register("accounts.antigravityLoginSubscribe", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, err := d.registerChatAuthSub("antigravityLogin", "", call, p.SubscriptionID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"subscriptionId": rec.ID, "subscribed": true}, nil
	})

	r.Register("accounts.antigravityLoginUnsubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "unsubscribed": d.removeChatAuthSub("antigravityLogin", p.SubscriptionID)}, nil
	})

	r.Register("accounts.antigravityChatApiKeySave", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			APIKey string `json:"apiKey"`
			Key    string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := strings.TrimSpace(p.APIKey)
		if key == "" {
			key = strings.TrimSpace(p.Key)
		}
		if key == "" {
			return nil, fmt.Errorf("%w: apiKey is required", contracts.ErrInvalidParams)
		}
		if err := d.accounts.SetCredential(auth.ProviderAntigravityAccounts, antigravityChatKeyAcct, key); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "configured": true}, nil
	})

	r.Register("accounts.antigravityChatApiKeyClear", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if err := d.accounts.DeleteCredential(auth.ProviderAntigravityAccounts, antigravityChatKeyAcct); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "configured": false}, nil
	})

	r.Register("accounts.antigravityChatApiKeyStatus", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		has, err := d.accounts.HasCredential(auth.ProviderAntigravityAccounts, antigravityChatKeyAcct)
		if err != nil {
			return nil, err
		}
		return map[string]any{"configured": has}, nil
	})

	r.Register("accounts.antigravityChatAuthGet", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		hasKey, err := d.accounts.HasCredential(auth.ProviderAntigravityAccounts, antigravityChatKeyAcct)
		if err != nil {
			return nil, err
		}
		ps, err := d.accounts.Status(auth.ProviderAntigravityAccounts)
		if err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		mode := st.antigravityMode
		st.mu.Unlock()
		return map[string]any{
			"mode":              mode,
			"apiKeyConfigured":  hasKey,
			"selectedAccountId": ps.SelectedAccountID,
			"accountCount":      ps.AccountCount,
		}, nil
	})

	r.Register("accounts.antigravityChatAuthDetect", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		hasKey, err := d.accounts.HasCredential(auth.ProviderAntigravityAccounts, antigravityChatKeyAcct)
		if err != nil {
			return nil, err
		}
		ps, err := d.accounts.Status(auth.ProviderAntigravityAccounts)
		if err != nil {
			return nil, err
		}
		recommended := "none"
		if hasKey {
			recommended = "apiKey"
		} else if ps.SelectedAccountID != "" {
			recommended = "oauth"
		}
		return map[string]any{
			"apiKeyConfigured":  hasKey,
			"hasAccount":        ps.AccountCount > 0,
			"selectedAccountId": ps.SelectedAccountID,
			"recommendedMode":   recommended,
		}, nil
	})

	r.Register("accounts.antigravityChatAuthApply", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Mode string `json:"mode"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		switch p.Mode {
		case "none", "apiKey", "oauth":
		default:
			return nil, fmt.Errorf("%w: unsupported antigravity auth mode %q", contracts.ErrInvalidParams, p.Mode)
		}
		st := d.chatAuthState()
		st.mu.Lock()
		st.antigravityMode = p.Mode
		st.mu.Unlock()
		return map[string]any{"ok": true, "mode": p.Mode}, nil
	})

	r.Register("accounts.antigravityChatSignInStart", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return d.startSignInFlow(ctx, "antigravity-chat", "antigravity:chat", string(auth.ProviderAntigravityAccounts), d.cfg.HostID)
	})

	r.Register("accounts.antigravityChatSignInComplete", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FlowID       string  `json:"flowId"`
			AccessToken  string  `json:"accessToken"`
			RefreshToken *string `json:"refreshToken"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		flow, res, err := d.completeSignInFlow(p.FlowID, "antigravity:chat", p.AccessToken, p.RefreshToken)
		if err != nil {
			return nil, err
		}
		if !res.Superseded && p.AccessToken != "" {
			if err := d.accounts.SetCredential(auth.ProviderAntigravityAccounts, "chat-oauth", p.AccessToken); err != nil {
				return nil, err
			}
		}
		return map[string]any{
			"flowId":     flow.ID,
			"status":     flow.Status,
			"superseded": res.Superseded,
			"generation": res.Generation,
		}, nil
	})

	r.Register("accounts.antigravityChatSignInCancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FlowID string `json:"flowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.cancelSignInFlow(p.FlowID, "antigravity:chat"); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "flowId": p.FlowID, "cancelled": true}, nil
	})

	r.Register("accounts.antigravityChatSignInSubscribe", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, err := d.registerChatAuthSub("antigravityChatSignIn", "", call, p.SubscriptionID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"subscriptionId": rec.ID, "subscribed": true}, nil
	})

	// DeepSeek credentials (3)
	d.registerCredentialHandlers(r,
		"accounts.deepseekSaveApiKey",
		"accounts.deepseekClearApiKey",
		"accounts.deepseekCredentialsStatus",
		auth.ProviderDeepSeek,
	)

	// MiniMax credentials (5)
	r.Register("accounts.minimaxSaveApiKey", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			APIKey string `json:"apiKey"`
			Key    string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := strings.TrimSpace(p.APIKey)
		if key == "" {
			key = strings.TrimSpace(p.Key)
		}
		if key == "" {
			return nil, fmt.Errorf("%w: apiKey is required", contracts.ErrInvalidParams)
		}
		if err := d.accounts.SetCredential(auth.ProviderMinimax, providerAPIKeyAcct, key); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "provider": auth.ProviderMinimax, "apiKeyConfigured": true}, nil
	})
	r.Register("accounts.minimaxClearApiKey", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if err := d.accounts.DeleteCredential(auth.ProviderMinimax, providerAPIKeyAcct); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "provider": auth.ProviderMinimax, "apiKeyConfigured": false}, nil
	})
	r.Register("accounts.minimaxSaveSessionCookie", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Cookie        string `json:"cookie"`
			SessionCookie string `json:"sessionCookie"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		val := strings.TrimSpace(p.SessionCookie)
		if val == "" {
			val = strings.TrimSpace(p.Cookie)
		}
		if val == "" {
			return nil, fmt.Errorf("%w: sessionCookie is required", contracts.ErrInvalidParams)
		}
		if err := d.accounts.SetCredential(auth.ProviderMinimax, providerSessionCookieAct, val); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "provider": auth.ProviderMinimax, "sessionCookieConfigured": true}, nil
	})
	r.Register("accounts.minimaxClearSessionCookie", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if err := d.accounts.DeleteCredential(auth.ProviderMinimax, providerSessionCookieAct); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "provider": auth.ProviderMinimax, "sessionCookieConfigured": false}, nil
	})
	r.Register("accounts.minimaxCredentialsStatus", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		hasKey, err := d.accounts.HasCredential(auth.ProviderMinimax, providerAPIKeyAcct)
		if err != nil {
			return nil, err
		}
		hasCookie, err := d.accounts.HasCredential(auth.ProviderMinimax, providerSessionCookieAct)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"provider":                auth.ProviderMinimax,
			"apiKeyConfigured":        hasKey,
			"sessionCookieConfigured": hasCookie,
			"credentialConfigured":    hasKey || hasCookie,
		}, nil
	})

	// ZCode Plan credentials (3)
	d.registerCredentialHandlers(r,
		"accounts.zcodePlanSaveApiKey",
		"accounts.zcodePlanClearApiKey",
		"accounts.zcodePlanCredentialsStatus",
		auth.ProviderZcodePlan,
	)
}

// ---------------------------------------------------------------------------
// orcaAccount (9)
// ---------------------------------------------------------------------------

func (d *Daemon) registerOrcaAccountFacades(r *rpc.Router) {
	statusSnapshot := func() chatAuthOrcaAccountState {
		st := d.chatAuthState()
		st.mu.Lock()
		defer st.mu.Unlock()
		cp := st.orca
		cp.Orgs = slices.Clone(st.orca.Orgs)
		return cp
	}

	r.Register("orcaAccount.status", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		snap := statusSnapshot()
		return map[string]any{
			"signedIn":      snap.SignedIn,
			"userId":        snap.UserID,
			"email":         snap.Email,
			"displayName":   snap.DisplayName,
			"orgId":         snap.OrgID,
			"orgs":          snap.Orgs,
			"pendingFlowId": snap.PendingFlowID,
			"generation":    snap.Generation,
			"v2Latched":     d.authLatch != nil && d.authLatch.IsV2Latched(),
		}, nil
	})

	r.Register("orcaAccount.selectOrg", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			OrgID string `json:"orgId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.OrgID) == "" {
			return nil, fmt.Errorf("%w: orgId is required", contracts.ErrInvalidParams)
		}
		st := d.chatAuthState()
		st.mu.Lock()
		if !st.orca.SignedIn {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: not signed in to orca account", contracts.ErrUnauthorized)
		}
		st.orca.OrgID = p.OrgID
		if !slices.Contains(st.orca.Orgs, p.OrgID) {
			st.orca.Orgs = append(st.orca.Orgs, p.OrgID)
		}
		st.mu.Unlock()
		_ = d.persistChatAuthState(context.Background())
		d.chatAuthPublishEvent("orcaAccount.changed", map[string]any{"orgId": p.OrgID})
		return map[string]any{"ok": true, "orgId": p.OrgID}, nil
	})

	r.Register("orcaAccount.signIn.start", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		flow, err := d.startSignInFlow(ctx, "orca-account", orcaAccountLoginID, "orca", d.cfg.HostID)
		if err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		st.orca.PendingFlowID = flow.ID
		st.orca.Generation = flow.Generation
		st.mu.Unlock()
		_ = d.persistChatAuthState(ctx)
		return flow, nil
	})

	r.Register("orcaAccount.signIn.complete", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FlowID       string   `json:"flowId"`
			UserID       string   `json:"userId"`
			Email        string   `json:"email"`
			DisplayName  string   `json:"displayName"`
			OrgID        string   `json:"orgId"`
			Orgs         []string `json:"orgs"`
			AccessToken  string   `json:"accessToken"`
			RefreshToken *string  `json:"refreshToken"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		flowID := p.FlowID
		if flowID == "" {
			st := d.chatAuthState()
			st.mu.Lock()
			flowID = st.orca.PendingFlowID
			st.mu.Unlock()
		}
		flow, res, err := d.completeSignInFlow(flowID, orcaAccountLoginID, p.AccessToken, p.RefreshToken)
		if err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		st.orca.PendingFlowID = ""
		st.orca.Generation = res.Generation
		if !res.Superseded {
			st.orca.SignedIn = true
			st.orca.UserID = p.UserID
			st.orca.Email = p.Email
			st.orca.DisplayName = p.DisplayName
			st.orca.Orgs = slices.Clone(p.Orgs)
			if p.OrgID != "" {
				st.orca.OrgID = p.OrgID
			} else if len(p.Orgs) > 0 {
				st.orca.OrgID = p.Orgs[0]
			}
		}
		snap := st.orca
		st.mu.Unlock()
		_ = d.persistChatAuthState(context.Background())
		d.chatAuthPublishEvent("orcaAccount.changed", map[string]any{"signedIn": snap.SignedIn, "orgId": snap.OrgID})
		return map[string]any{
			"flowId":     flow.ID,
			"signedIn":   snap.SignedIn,
			"userId":     snap.UserID,
			"email":      snap.Email,
			"orgId":      snap.OrgID,
			"superseded": res.Superseded,
			"generation": res.Generation,
		}, nil
	})

	r.Register("orcaAccount.signIn.wait", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FlowID    string `json:"flowId"`
			TimeoutMs int    `json:"timeoutMs"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		flowID := p.FlowID
		if flowID == "" {
			st := d.chatAuthState()
			st.mu.Lock()
			flowID = st.orca.PendingFlowID
			st.mu.Unlock()
		}
		return d.waitSignInFlow(ctx, flowID, p.TimeoutMs)
	})

	r.Register("orcaAccount.signIn.cancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FlowID string `json:"flowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st := d.chatAuthState()
		st.mu.Lock()
		flowID := p.FlowID
		if flowID == "" {
			flowID = st.orca.PendingFlowID
		}
		st.orca.PendingFlowID = ""
		st.mu.Unlock()
		_ = d.persistChatAuthState(context.Background())
		if flowID != "" {
			if err := d.cancelSignInFlow(flowID, orcaAccountLoginID); err != nil {
				return nil, err
			}
		} else {
			d.authManager.LogoutLogin(orcaAccountLoginID)
		}
		return map[string]any{"ok": true, "cancelled": true}, nil
	})

	r.Register("orcaAccount.signOut", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.authManager.LogoutLogin(orcaAccountLoginID)
		st := d.chatAuthState()
		st.mu.Lock()
		st.orca = chatAuthOrcaAccountState{Generation: st.orca.Generation + 1}
		st.mu.Unlock()
		_ = d.persistChatAuthState(context.Background())
		d.chatAuthPublishEvent("orcaAccount.changed", map[string]any{"signedIn": false})
		return map[string]any{"ok": true, "signedIn": false}, nil
	})

	r.Register("orcaAccount.subscribe", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, err := d.registerChatAuthSub("orcaAccount", "", call, p.SubscriptionID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"subscriptionId": rec.ID, "subscribed": true}, nil
	})

	r.Register("orcaAccount.unsubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "unsubscribed": d.removeChatAuthSub("orcaAccount", p.SubscriptionID)}, nil
	})
}

// ---------------------------------------------------------------------------
// pairing (13)
// ---------------------------------------------------------------------------

func (d *Daemon) pairingEndpoints() (direct []map[string]any, relayEndpoints []map[string]any) {
	direct = []map[string]any{
		{"kind": "unix", "endpoint": d.cfg.SocketPath},
	}
	if port := d.WSPort(); port > 0 {
		direct = append(direct, map[string]any{
			"kind":     "ws",
			"endpoint": fmt.Sprintf("ws://%s:%d", d.cfg.BindHost, port),
		})
	} else if !d.cfg.DisableWS {
		direct = append(direct, map[string]any{
			"kind":     "ws",
			"endpoint": fmt.Sprintf("ws://%s:%d", d.cfg.BindHost, d.cfg.WSPort),
		})
	}
	st := d.chatAuthState()
	st.mu.Lock()
	rc := st.relayCfg
	st.mu.Unlock()
	relayURL := rc.RelayURL
	if relayURL == "" {
		relayURL = d.cfg.RelayBaseURL
	}
	if relayURL != "" {
		relayEndpoints = append(relayEndpoints, map[string]any{
			"kind":     "relay",
			"endpoint": relayURL,
			"hostId":   chatAuthFirstNonEmpty(rc.HostID, d.cfg.RelayHostID, d.cfg.HostID),
		})
	}
	if relayEndpoints == nil {
		relayEndpoints = []map[string]any{}
	}
	return direct, relayEndpoints
}

func chatAuthFirstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func (d *Daemon) createPairingOffer(kind, desktopID string, delegated bool, ttlSeconds int64) (map[string]any, error) {
	offerID, err := chatAuthOpaqueToken("off_", 12)
	if err != nil {
		return nil, err
	}
	code, err := chatAuthOpaqueToken("", 6)
	if err != nil {
		return nil, err
	}
	ticket, err := chatAuthOpaqueToken("tkt_", 24)
	if err != nil {
		return nil, err
	}
	ttl := defaultOfferTTL
	if ttlSeconds > 0 {
		ttl = time.Duration(ttlSeconds) * time.Second
	}
	now := time.Now().UTC()
	exp := now.Add(ttl)

	q := url.Values{}
	q.Set("offer", offerID)
	q.Set("code", code)
	q.Set("ticket", ticket)
	q.Set("host", d.cfg.BindHost)
	port := d.WSPort()
	if port == 0 {
		port = d.cfg.WSPort
	}
	q.Set("port", fmt.Sprintf("%d", port))
	if d.runtimeID != "" {
		q.Set("runtimeId", d.runtimeID)
	}
	var zeroKey [32]byte
	pubB64 := ""
	if d.wsKeyPair.PublicKey != zeroKey {
		pubB64 = base64.RawURLEncoding.EncodeToString(d.wsKeyPair.PublicKey[:])
		q.Set("pub", pubB64)
	}
	if delegated {
		q.Set("delegated", "1")
	}
	if desktopID != "" {
		q.Set("desktopId", desktopID)
	}
	uri := "orca://pair?" + q.Encode()
	tHash := chatAuthHashTicket(ticket)

	rec := &chatAuthPairingOfferRecord{
		OfferID:         offerID,
		Code:            code,
		TicketHash:      tHash,
		URI:             uri,
		DesktopID:       desktopID,
		Kind:            kind,
		DelegatedMobile: delegated,
		ExpiresAt:       exp,
		CreatedAt:       now,
	}
	st := d.chatAuthState()
	st.mu.Lock()
	st.offers[offerID] = rec
	st.tickets[tHash] = offerID
	st.mu.Unlock()

	direct, relayEps := d.pairingEndpoints()
	return map[string]any{
		"offerId":         offerID,
		"code":            code,
		"ticket":          ticket,
		"uri":             uri,
		"desktopId":       desktopID,
		"kind":            kind,
		"delegatedMobile": delegated,
		"publicKey":       pubB64,
		"v2Latched":       d.authLatch != nil && d.authLatch.IsV2Latched(),
		"expiresAt":       exp.Format(time.RFC3339Nano),
		"endpoints":       append(direct, relayEps...),
	}, nil
}

func (d *Daemon) mergedPairedDevices() []chatAuthPairedDeviceRecord {
	st := d.chatAuthState()
	st.mu.Lock()
	byID := make(map[string]chatAuthPairedDeviceRecord, len(st.devices))
	for id, dev := range st.devices {
		byID[id] = *dev
	}
	st.mu.Unlock()

	for _, rec := range d.ListPairedDevices() {
		if existing, ok := byID[rec.DeviceID]; ok {
			if existing.Scope == "" {
				existing.Scope = string(rec.Scope)
			}
			if rec.Scope == rpc.CallerScopeMobile {
				existing.DelegatedMobile = true
			}
			if rec.Revoked {
				existing.Revoked = true
			}
			byID[rec.DeviceID] = existing
			continue
		}
		kind := "desktop"
		delegated := false
		if rec.Scope == rpc.CallerScopeMobile {
			kind = "mobile"
			delegated = true
		}
		createdAt := time.UnixMilli(rec.CreatedAt).UTC()
		byID[rec.DeviceID] = chatAuthPairedDeviceRecord{
			DeviceID:        rec.DeviceID,
			Name:            rec.DeviceID,
			Kind:            kind,
			Scope:           string(rec.Scope),
			DelegatedMobile: delegated,
			Revoked:         rec.Revoked,
			CreatedAt:       createdAt,
			LastSeenAt:      createdAt,
		}
	}

	out := make([]chatAuthPairedDeviceRecord, 0, len(byID))
	for _, dev := range byID {
		if d.authManager != nil && d.authManager.IsPairingRevoked(dev.DeviceID) {
			dev.Revoked = true
		}
		out = append(out, dev)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DeviceID < out[j].DeviceID })
	return out
}

func (d *Daemon) revokeDeviceByID(deviceID string) (int, error) {
	if strings.TrimSpace(deviceID) == "" {
		return 0, fmt.Errorf("%w: deviceId is required", contracts.ErrInvalidParams)
	}
	if err := d.RevokePairedDeviceToken(deviceID); err != nil {
		return 0, err
	}
	st := d.chatAuthState()
	st.mu.Lock()
	if dev, ok := st.devices[deviceID]; ok {
		dev.Revoked = true
	}
	st.mu.Unlock()
	closed := 0
	d.chatAuthPublishEvent("pairing.revoked", map[string]any{"deviceId": deviceID, "socketsClosed": closed})
	return closed, nil
}

func isLoopbackEndpointURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Hostname() == "" {
		return true
	}
	h := strings.ToLower(u.Hostname())
	if h == "localhost" || h == "127.0.0.1" || h == "::1" || strings.HasPrefix(h, "127.") {
		return true
	}
	return false
}

func (d *Daemon) resolveMobilePairingEndpoint(clientEndpoint string) (string, bool) {
	livePort := d.WSPort()
	port := livePort
	if port == 0 {
		port = d.cfg.WSPort
	}
	if port <= 0 {
		port = contracts.DefaultWebSocketPort
	}
	// Collect Tailscale CGNAT (100.64.0.0/10) IPv4 and private LAN IPv4.
	var tailscaleIP, lanIP string
	if ifaces, err := net.Interfaces(); err == nil {
		for _, iface := range ifaces {
			if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
				continue
			}
			addrs, err := iface.Addrs()
			if err != nil {
				continue
			}
			for _, a := range addrs {
				ipNet, ok := a.(*net.IPNet)
				if !ok || ipNet.IP == nil {
					continue
				}
				ip4 := ipNet.IP.To4()
				if ip4 == nil || ip4.IsLoopback() || ip4.IsLinkLocalUnicast() {
					continue
				}
				if ip4[0] == 100 && ip4[1] >= 64 && ip4[1] <= 127 {
					if tailscaleIP == "" {
						tailscaleIP = ip4.String()
					}
				} else if lanIP == "" {
					lanIP = ip4.String()
				}
			}
		}
	}
	// If the browser is on a .ts.net HTTPS origin (e.g. Tailscale Serve) AND a direct
	// Tailscale IP TCP listener is reachable (e.g. `tailscale serve --tcp=6768`), prefer
	// ws://<tailscaleIP>:<port> for mobile QR codes so iOS 5G / iCloud Private Relay
	// never blocks .ts.net DNS/HTTPS resolution.
	ep := strings.TrimSpace(clientEndpoint)
	if livePort > 0 && tailscaleIP != "" && strings.Contains(strings.ToLower(ep), ".ts.net") {
		addr := net.JoinHostPort(tailscaleIP, fmt.Sprintf("%d", livePort))
		if c, err := net.DialTimeout("tcp", addr, 150*time.Millisecond); err == nil {
			_ = c.Close()
			return fmt.Sprintf("ws://%s:%d", tailscaleIP, livePort), true
		}
	}
	if ep != "" && !isLoopbackEndpointURL(ep) {
		return ep, true
	}
	if tailscaleIP != "" {
		return fmt.Sprintf("ws://%s:%d", tailscaleIP, port), true
	}
	if lanIP != "" {
		return fmt.Sprintf("ws://%s:%d", lanIP, port), true
	}
	if ep != "" {
		return ep, false
	}
	bind := d.cfg.BindHost
	if bind == "" || bind == "0.0.0.0" {
		bind = "127.0.0.1"
	}
	return fmt.Sprintf("ws://%s:%d", bind, port), false
}

func (d *Daemon) claimPendingMobileOffer(token, hashHex string) (rpc.DeviceIdentity, bool) {
	chatAuthStatesMu.Lock()
	st := chatAuthStates[d]
	chatAuthStatesMu.Unlock()
	if st == nil {
		return rpc.DeviceIdentity{}, false
	}
	now := time.Now().UTC()
	st.mu.Lock()
	var matched *pendingMobileOfferRecord
	for h, rec := range st.pendingMobileTokens {
		if now.After(rec.ExpiresAt) {
			delete(st.pendingMobileTokens, h)
			continue
		}
		if h == hashHex {
			matched = rec
			delete(st.pendingMobileTokens, h)
		}
	}
	st.mu.Unlock()
	if matched == nil {
		return rpc.DeviceIdentity{}, false
	}
	if d.authManager != nil && d.authManager.IsPairingRevoked(matched.DeviceID) {
		return rpc.DeviceIdentity{}, false
	}
	if err := d.RegisterPairedDeviceToken(matched.DeviceID, token, rpc.CallerScopeMobile); err != nil {
		return rpc.DeviceIdentity{}, false
	}
	st.mu.Lock()
	st.devices[matched.DeviceID] = &chatAuthPairedDeviceRecord{
		DeviceID:        matched.DeviceID,
		DesktopID:       matched.DesktopID,
		Name:            "Orca Mobile",
		Kind:            "mobile",
		Scope:           string(rpc.CallerScopeMobile),
		E2EEVersion:     2,
		DelegatedMobile: true,
		CreatedAt:       now,
		LastSeenAt:      now,
	}
	st.mu.Unlock()
	return rpc.DeviceIdentity{
		DeviceID:        matched.DeviceID,
		Scope:           rpc.CallerScopeMobile,
		Token:           token,
		DelegatedMobile: true,
	}, true
}

func (d *Daemon) registerPairingFacades(r *rpc.Router) {
	r.Register("pairing.createOffer", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TTLSeconds int64 `json:"ttlSeconds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.createPairingOffer("desktop", "", false, p.TTLSeconds)
	})

	r.Register("pairing.exchangeTicket", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Ticket    string `json:"ticket"`
			DeviceID  string `json:"deviceId"`
			Name      string `json:"name"`
			PublicKey string `json:"publicKey"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Ticket) == "" {
			return nil, fmt.Errorf("%w: ticket is required", contracts.ErrInvalidParams)
		}
		tHash := chatAuthHashTicket(p.Ticket)
		st := d.chatAuthState()
		st.mu.Lock()
		offerID, ok := st.tickets[tHash]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: invalid pairing ticket", contracts.ErrUnauthorized)
		}
		offer := st.offers[offerID]
		if offer == nil || offer.Used || time.Now().UTC().After(offer.ExpiresAt) {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: pairing ticket expired or already used", contracts.ErrUnauthorized)
		}
		offer.Used = true
		delete(st.tickets, tHash)
		kind := offer.Kind
		desktopID := offer.DesktopID
		delegated := offer.DelegatedMobile
		st.mu.Unlock()

		deviceID := strings.TrimSpace(p.DeviceID)
		if deviceID == "" {
			var err error
			deviceID, err = chatAuthOpaqueToken("dev_", 12)
			if err != nil {
				return nil, err
			}
		}
		if d.authManager.IsPairingRevoked(deviceID) {
			return nil, contracts.ErrPairingRevoked
		}
		tok, err := chatAuthOpaqueToken("ptok_", 24)
		if err != nil {
			return nil, err
		}
		scope := rpc.CallerScopePaired
		if delegated || kind == "mobile" || kind == "delegated-mobile" {
			scope = rpc.CallerScopeMobile
		}
		if err := d.RegisterPairedDeviceToken(deviceID, tok, scope); err != nil {
			return nil, err
		}
		now := time.Now().UTC()
		name := p.Name
		if name == "" {
			name = deviceID
		}
		dev := &chatAuthPairedDeviceRecord{
			DeviceID:        deviceID,
			DesktopID:       desktopID,
			Name:            name,
			Kind:            kind,
			Scope:           string(scope),
			PublicKey:       p.PublicKey,
			DelegatedMobile: delegated,
			CreatedAt:       now,
			LastSeenAt:      now,
		}
		st.mu.Lock()
		st.devices[deviceID] = dev
		st.mu.Unlock()
		return map[string]any{
			"deviceId":        deviceID,
			"name":            name,
			"kind":            kind,
			"desktopId":       desktopID,
			"delegatedMobile": delegated,
			"scope":           dev.Scope,
			"token":           tok,
			"v2Latched":       d.authLatch != nil && d.authLatch.IsV2Latched(),
		}, nil
	})

	r.Register("pairing.registerDeviceKey", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DeviceID           string `json:"deviceId"`
			PublicKey          string `json:"publicKey"`
			DevicePublicKeyB64 string `json:"devicePublicKeyB64"`
			DeviceProofB64     string `json:"deviceProofB64"`
			DeviceLabel        string `json:"deviceLabel"`
			Name               string `json:"name"`
			E2EEVersion        int    `json:"e2eeVersion"`
			Ephemeral          bool   `json:"ephemeral"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		pubKey := strings.TrimSpace(p.PublicKey)
		if pubKey == "" {
			pubKey = strings.TrimSpace(p.DevicePublicKeyB64)
		}
		devID := strings.TrimSpace(p.DeviceID)
		if devID == "" && pubKey != "" {
			genID, err := chatAuthOpaqueToken("dev", 8)
			if err != nil {
				return nil, err
			}
			devID = genID
		}
		if devID == "" || pubKey == "" {
			return nil, fmt.Errorf("%w: deviceId and publicKey are required", contracts.ErrInvalidParams)
		}
		if d.authManager.IsPairingRevoked(devID) {
			return nil, contracts.ErrPairingRevoked
		}
		if p.E2EEVersion == 0 && p.DevicePublicKeyB64 != "" {
			p.E2EEVersion = 2
		}
		if p.E2EEVersion >= 2 && d.authLatch != nil {
			if err := d.authLatch.MarkV2Authenticated(devID); err != nil {
				return nil, err
			}
		}
		scope := call.Scope
		if scope != rpc.CallerScopeMobile && scope != rpc.CallerScopePaired {
			scope = rpc.CallerScopePaired
		}
		_ = d.RegisterPairedDeviceKey(devID, pubKey, scope)
		now := time.Now().UTC()
		st := d.chatAuthState()
		st.mu.Lock()
		dev, ok := st.devices[devID]
		if !ok {
			dev = &chatAuthPairedDeviceRecord{
				DeviceID:  devID,
				Name:      chatAuthFirstNonEmpty(p.DeviceLabel, p.Name, devID),
				Kind:      "desktop",
				Scope:     string(scope),
				CreatedAt: now,
			}
			st.devices[devID] = dev
		}
		dev.PublicKey = pubKey
		if p.E2EEVersion > dev.E2EEVersion {
			dev.E2EEVersion = p.E2EEVersion
		}
		dev.LastSeenAt = now
		st.mu.Unlock()
		return map[string]any{
			"ok":                 true,
			"deviceId":           devID,
			"publicKey":          pubKey,
			"devicePublicKeyB64": pubKey,
			"e2eeVersion":        dev.E2EEVersion,
			"v2Latched":          d.authLatch != nil && d.authLatch.IsPeerV2Latched(devID),
		}, nil
	})

	r.Register("pairing.listDevices", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"devices": d.mergedPairedDevices()}, nil
	})

	r.Register("pairing.revokeDevice", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DeviceID string `json:"deviceId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		closed, err := d.revokeDeviceByID(p.DeviceID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "deviceId": p.DeviceID, "socketsClosed": closed}, nil
	})

	r.Register("pairing.getEndpoints", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		direct, relayEps := d.pairingEndpoints()
		return map[string]any{
			"direct":    direct,
			"relay":     relayEps,
			"endpoints": append(direct, relayEps...),
		}, nil
	})

	r.Register("pairing.getDirectEndpoints", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		direct, _ := d.pairingEndpoints()
		return map[string]any{"endpoints": direct}, nil
	})

	r.Register("pairing.provisionRelay", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DeviceID       string `json:"deviceId"`
			RelayURL       string `json:"relayUrl"`
			ExpectedHostID string `json:"expectedHostId"`
			HostID         string `json:"hostId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.DeviceID != "" && d.authManager.IsPairingRevoked(p.DeviceID) {
			return nil, contracts.ErrPairingRevoked
		}
		hostID := chatAuthFirstNonEmpty(p.HostID, d.cfg.RelayHostID, d.cfg.HostID)
		if p.ExpectedHostID != "" {
			if err := d.authManager.VerifyRelayHostID(p.ExpectedHostID, hostID); err != nil {
				return nil, err
			}
		}
		relayURL := chatAuthFirstNonEmpty(p.RelayURL, d.cfg.RelayBaseURL)
		if relayURL == "" {
			return nil, fmt.Errorf("%w: relayUrl is required", contracts.ErrInvalidParams)
		}
		now := time.Now().UTC()
		st := d.chatAuthState()
		st.mu.Lock()
		st.relayCfg = chatAuthRelayProvisionState{
			Provisioned: true,
			HostID:      hostID,
			RelayURL:    relayURL,
			UpdatedAt:   now,
		}
		st.mu.Unlock()
		return map[string]any{
			"provisioned": true,
			"hostId":      hostID,
			"relayUrl":    relayURL,
			"connected":   d.RelayConnected(),
			"updatedAt":   now.Format(time.RFC3339Nano),
		}, nil
	})

	r.Register("pairing.pairedDesktop.createMobileOffer", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DesktopID      string `json:"desktopId"`
			TTLSeconds     int64  `json:"ttlSeconds"`
			ConnectionMode string `json:"connectionMode"`
			Rotate         bool   `json:"rotate"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		desktopID := chatAuthFirstNonEmpty(p.DesktopID, call.DeviceID)
		if desktopID != "" && d.authManager != nil && d.authManager.IsPairingRevoked(desktopID) {
			return nil, contracts.ErrPairingRevoked
		}
		base, err := d.createPairingOffer("mobile", desktopID, true, p.TTLSeconds)
		if err != nil {
			return nil, err
		}

		// Mint a genuine upstream PairingOffer v2 QR payload (orca://pair?code=<base64url(JSON)>)
		// with a real X25519 host public key and pending mobile device token that automatically
		// promotes into a persisted mobile device when the phone connects.
		deviceID, err := chatAuthOpaqueToken("mob_", 8)
		if err != nil {
			return nil, err
		}
		devToken, err := chatAuthOpaqueToken("tok_", 24)
		if err != nil {
			return nil, err
		}
		endpoint, direct := d.resolveMobilePairingEndpoint(call.ClientEndpoint)
		var zeroKey [32]byte
		pubBytes := d.wsKeyPair.PublicKey
		if pubBytes == zeroKey {
			if kp, kerr := loadOrGenerateHostKeyPair(d.cfg.DataRoot); kerr == nil {
				pubBytes = kp.PublicKey
			}
		}
		pubStdB64 := base64.StdEncoding.EncodeToString(pubBytes[:])

		payloadObj := map[string]any{
			"v":              2,
			"endpoint":       endpoint,
			"deviceToken":    devToken,
			"publicKeyB64":   pubStdB64,
			"pairedDeviceId": deviceID,
			"scope":          "mobile",
		}
		payloadJSON, err := json.Marshal(payloadObj)
		if err != nil {
			return nil, err
		}
		pairingURL := "orca://pair?code=" + base64.RawURLEncoding.EncodeToString(payloadJSON)

		ttl := defaultOfferTTL
		if p.TTLSeconds > 0 {
			ttl = time.Duration(p.TTLSeconds) * time.Second
		}
		exp := time.Now().UTC().Add(ttl)

		sum := sha256.Sum256([]byte(devToken))
		hashHex := hex.EncodeToString(sum[:])
		st := d.chatAuthState()
		st.mu.Lock()
		if p.Rotate {
			for h, existing := range st.pendingMobileTokens {
				if existing.DesktopID == desktopID {
					delete(st.pendingMobileTokens, h)
				}
			}
		}
		st.pendingMobileTokens[hashHex] = &pendingMobileOfferRecord{
			DeviceID:       deviceID,
			TokenSHA256Hex: hashHex,
			DesktopID:      desktopID,
			ExpiresAt:      exp,
		}
		st.mu.Unlock()

		connMode := "local-only"
		if p.ConnectionMode == "automatic" && d.RelayConnected() {
			connMode = "automatic"
		}

		base["available"] = true
		base["pairingUrl"] = pairingURL
		base["deviceId"] = deviceID
		base["connectionMode"] = connMode
		base["direct"] = direct
		base["offerExpiresAt"] = exp.UnixMilli()
		base["endpoint"] = endpoint
		return base, nil
	})

	r.Register("pairing.pairedDesktop.listMobile", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DesktopID string `json:"desktopId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		all := d.mergedPairedDevices()
		out := make([]map[string]any, 0)
		for _, dev := range all {
			if !dev.DelegatedMobile && dev.Kind != "mobile" && dev.Kind != "delegated-mobile" {
				continue
			}
			if p.DesktopID != "" && dev.DesktopID != p.DesktopID {
				continue
			}
			var lastSeen any = nil
			if !dev.LastSeenAt.IsZero() {
				lastSeen = dev.LastSeenAt.UnixMilli()
			}
			name := dev.Name
			if name == "" {
				name = "Orca Mobile"
			}
			out = append(out, map[string]any{
				"deviceId":        dev.DeviceID,
				"desktopId":       dev.DesktopID,
				"name":            name,
				"kind":            dev.Kind,
				"scope":           dev.Scope,
				"delegatedMobile": dev.DelegatedMobile,
				"pairedAt":        dev.CreatedAt.UnixMilli(),
				"lastSeenAt":      lastSeen,
			})
		}
		return map[string]any{"devices": out}, nil
	})

	r.Register("pairing.pairedDesktop.revokeMobile", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DeviceID string `json:"deviceId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		existed := false
		for _, dev := range d.mergedPairedDevices() {
			if dev.DeviceID == p.DeviceID {
				existed = true
				break
			}
		}
		closed, err := d.revokeDeviceByID(p.DeviceID)
		if err != nil {
			return nil, err
		}
		status := "revoked"
		if !existed && closed == 0 {
			status = "not_found"
		}
		return map[string]any{"status": status, "ok": true, "deviceId": p.DeviceID, "socketsClosed": closed}, nil
	})

	r.Register("pairing.delegatedMobileDevice.createOffer", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DesktopID  string `json:"desktopId"`
			TTLSeconds int64  `json:"ttlSeconds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.createPairingOffer("delegated-mobile", p.DesktopID, true, p.TTLSeconds)
	})

	r.Register("pairing.delegatedMobileDevice.sync", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DeviceID  string `json:"deviceId"`
			DesktopID string `json:"desktopId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		checkID := chatAuthFirstNonEmpty(p.DeviceID, call.DeviceID)
		if checkID != "" && d.authManager.IsPairingRevoked(checkID) {
			return nil, contracts.ErrPairingRevoked
		}
		all := d.mergedPairedDevices()
		devices := make([]chatAuthPairedDeviceRecord, 0)
		for _, dev := range all {
			if !dev.DelegatedMobile {
				continue
			}
			if p.DesktopID != "" && dev.DesktopID != p.DesktopID {
				continue
			}
			devices = append(devices, dev)
		}
		return map[string]any{
			"synced":    true,
			"devices":   devices,
			"v2Latched": d.authLatch != nil && d.authLatch.IsV2Latched(),
		}, nil
	})
}
