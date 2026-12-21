package registry

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// HookServer limits and defaults.
const (
	DefaultMaxHookBodyBytes int64 = 1 << 20 // 1 MiB
	DefaultHookTokenBytes         = 32
	DefaultHookReadTimeout        = 10 * time.Second
	DefaultHookWriteTimeout       = time.Duration(approvals.HoldBudgetMs+5000) * time.Millisecond
)

// HookServerConfig configures the unified loopback-only HTTP hook listener.
type HookServerConfig struct {
	Token         string
	Registry      *Registry
	Store         *AgentStatusStore
	Approvals     *approvals.ApprovalBook
	MaxBodyBytes  int64
	PermissionTTL time.Duration
	OnPermission  func(hold *approvals.PermissionHold, payload HookPayload)
}

// HookPayload is the normalized JSON payload accepted by /hook and /hook/{provider}.
type HookPayload struct {
	ProviderID        string            `json:"providerId,omitempty"`
	Agent             string            `json:"agent,omitempty"`
	Event             string            `json:"event,omitempty"`
	HookEventName     string            `json:"hook_event_name,omitempty"`
	PaneKey           string            `json:"paneKey,omitempty"`
	PTYID             string            `json:"ptyId,omitempty"`
	WorktreeID        string            `json:"worktreeId,omitempty"`
	ConnectionID      string            `json:"connectionId,omitempty"`
	ExecutionHost     string            `json:"executionHost,omitempty"`
	WSLDistro         string            `json:"wslDistro,omitempty"`
	ProviderSessionID string            `json:"providerSessionId,omitempty"`
	Locator           string            `json:"locator,omitempty"`
	ParentPaneKey     string            `json:"parentPaneKey,omitempty"`
	State             AgentState        `json:"state,omitempty"`
	Revision          uint64            `json:"revision,omitempty"`
	IncarnationID     uint64            `json:"incarnationId,omitempty"`
	HoldID            string            `json:"holdId,omitempty"`
	PersonOnly        bool              `json:"personOnly,omitempty"`
	EndedByUser       bool              `json:"endedByUser,omitempty"`
	PreserveResume    bool              `json:"preserveResume,omitempty"`
	Facts             map[string]string `json:"facts,omitempty"`
}

// HookResponse is the JSON response returned by the hook server.
type HookResponse struct {
	Accepted bool                       `json:"accepted"`
	Applied  bool                       `json:"applied,omitempty"`
	Decision contracts.ApprovalDecision `json:"decision,omitempty"`
	Reason   string                     `json:"reason,omitempty"`
	Revision uint64                     `json:"revision,omitempty"`
}

// HookServer is the unified loopback-only HTTP listener for agent hooks.
// It validates bearer/secret tokens in constant time, enforces strict body-size
// and transport rules, normalizes lifecycle events into AgentStatusStore, and
// routes permission holds into T-09 internal/agent/approvals.
type HookServer struct {
	token         []byte
	registry      *Registry
	store         *AgentStatusStore
	approvals     *approvals.ApprovalBook
	maxBodyBytes  int64
	permissionTTL time.Duration
	onPermission  func(hold *approvals.PermissionHold, payload HookPayload)

	mu       sync.Mutex
	listener net.Listener
	server   *http.Server
	url      string
	addr     string

	unattributed atomic.Uint64
}

// NewHookServer constructs a HookServer with sane fail-closed defaults.
func NewHookServer(cfg HookServerConfig) (*HookServer, error) {
	token := strings.TrimSpace(cfg.Token)
	if token == "" {
		raw := make([]byte, DefaultHookTokenBytes)
		if _, err := rand.Read(raw); err != nil {
			return nil, fmt.Errorf("generate hook token: %w", err)
		}
		token = hex.EncodeToString(raw)
	}
	reg := cfg.Registry
	if reg == nil {
		reg = NewRegistry()
	}
	store := cfg.Store
	if store == nil {
		store = NewAgentStatusStore()
	}
	book := cfg.Approvals
	if book == nil {
		book = approvals.NewApprovalBook()
	}
	maxBytes := cfg.MaxBodyBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxHookBodyBytes
	}
	permTTL := cfg.PermissionTTL
	if permTTL <= 0 {
		permTTL = time.Duration(approvals.HoldBudgetMs) * time.Millisecond
	}

	s := &HookServer{
		token:         []byte(token),
		registry:      reg,
		store:         store,
		approvals:     book,
		maxBodyBytes:  maxBytes,
		permissionTTL: permTTL,
		onPermission:  cfg.OnPermission,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/hook", s.handleHook)
	mux.HandleFunc("/hook/", s.handleHook)
	s.server = &http.Server{
		Handler:      mux,
		ReadTimeout:  DefaultHookReadTimeout,
		WriteTimeout: DefaultHookWriteTimeout,
	}
	return s, nil
}

// Start binds strictly to 127.0.0.1:0 and begins serving requests.
func (s *HookServer) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return nil
	}
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("listen loopback hook server: %w", err)
	}
	s.listener = ln
	s.addr = ln.Addr().String()
	s.url = "http://" + s.addr + "/hook"
	go func() {
		_ = s.server.Serve(ln)
	}()
	return nil
}

// Close gracefully shuts down the HTTP listener.
func (s *HookServer) Close(ctx context.Context) error {
	s.mu.Lock()
	srv := s.server
	s.listener = nil
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	return srv.Shutdown(ctx)
}

// URL returns the base hook endpoint URL (http://127.0.0.1:<port>/hook).
func (s *HookServer) URL() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.url
}

// Addr returns the bound loopback address (127.0.0.1:<port>).
func (s *HookServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

// Token returns the daemon bearer token required for hook requests.
func (s *HookServer) Token() string {
	return string(s.token)
}

// UnattributedCount returns the number of accepted hook deliveries that carried an empty paneKey.
func (s *HookServer) UnattributedCount() uint64 {
	return s.unattributed.Load()
}

// Handler returns the underlying http.Handler (useful for httptest without binding a port).
func (s *HookServer) Handler() http.Handler {
	return s.server.Handler
}

func (s *HookServer) authorize(r *http.Request) bool {
	var supplied string
	if auth := r.Header.Get("Authorization"); auth != "" {
		const prefix = "Bearer "
		if !strings.HasPrefix(auth, prefix) {
			return false
		}
		supplied = strings.TrimSpace(strings.TrimPrefix(auth, prefix))
	} else if hdr := r.Header.Get("X-Orca-Hook-Token"); hdr != "" {
		supplied = strings.TrimSpace(hdr)
	}
	if supplied == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(supplied), s.token) == 1
}

func isLoopbackAddr(addr string) bool {
	if addr == "" {
		return false
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *HookServer) handleHook(w http.ResponseWriter, r *http.Request) {
	// Defense-in-depth: reject non-loopback peers even if wrapped in a custom handler.
	if r.RemoteAddr != "" && !isLoopbackAddr(r.RemoteAddr) {
		writeJSON(w, http.StatusForbidden, HookResponse{Accepted: false, Reason: "loopback_only"})
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSON(w, http.StatusMethodNotAllowed, HookResponse{Accepted: false, Reason: "method_not_allowed"})
		return
	}
	if !s.authorize(r) {
		writeJSON(w, http.StatusUnauthorized, HookResponse{Accepted: false, Reason: "unauthorized"})
		return
	}

	if ct := r.Header.Get("Content-Type"); ct != "" {
		mediaType, _, err := mime.ParseMediaType(ct)
		if err != nil || mediaType != "application/json" {
			writeJSON(w, http.StatusUnsupportedMediaType, HookResponse{Accepted: false, Reason: "unsupported_content_type"})
			return
		}
	}

	r.Body = http.MaxBytesReader(w, r.Body, s.maxBodyBytes)
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, HookResponse{Accepted: false, Reason: "payload_too_large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, HookResponse{Accepted: false, Reason: "read_body_failed"})
		return
	}

	var payload HookPayload
	if len(strings.TrimSpace(string(bodyBytes))) > 0 {
		dec := json.NewDecoder(strings.NewReader(string(bodyBytes)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&payload); err != nil {
			writeJSON(w, http.StatusBadRequest, HookResponse{Accepted: false, Reason: "invalid_json"})
			return
		}
	}

	// Resolve provider ID from path suffix /hook/{provider}, payload.ProviderID, or payload.Agent.
	providerID := strings.TrimSpace(strings.TrimPrefix(r.URL.Path, "/hook/"))
	if providerID == "/hook" || providerID == "" {
		providerID = payload.ProviderID
	}
	if providerID == "" {
		providerID = payload.Agent
	}
	if providerID != "" {
		if spec, ok := s.registry.Get(providerID); ok {
			providerID = spec.ID
		} else {
			writeJSON(w, http.StatusBadRequest, HookResponse{Accepted: false, Reason: "unknown_provider"})
			return
		}
	}
	payload.ProviderID = providerID

	eventName := payload.Event
	if eventName == "" {
		eventName = payload.HookEventName
	}

	// Aligned with server-transport-rules.ts: keep unattributed deliveries visible without crashing.
	paneKey := strings.TrimSpace(payload.PaneKey)
	if paneKey == "" {
		s.unattributed.Add(1)
		writeJSON(w, http.StatusOK, HookResponse{Accepted: true, Applied: false, Reason: "empty_pane_key"})
		return
	}
	payload.PaneKey = paneKey

	// Route interactive permission requests into T-09 ApprovalBook.
	if isPermissionEvent(eventName) {
		s.handlePermissionHook(w, r, payload)
		return
	}

	// Route pane/session exits to tombstones so stale events cannot resurrect cleared status.
	if isExitEvent(eventName) {
		tomb, err := s.store.TombstonePaneExit(paneKey, payload.IncarnationID, payload.EndedByUser, payload.PreserveResume)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, HookResponse{Accepted: false, Reason: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, HookResponse{Accepted: true, Applied: true, Revision: tomb.Revision})
		return
	}

	state := payload.State
	if state == "" {
		state = normalizeEventState(eventName)
	}
	entry, applied, err := s.store.Apply(StatusUpdate{
		PaneKey:    paneKey,
		ProviderID: providerID,
		ProviderKey: AgentProviderKey{
			ExecutionHost:     payload.ExecutionHost,
			WSLDistro:         payload.WSLDistro,
			Agent:             providerID,
			ProviderSessionID: payload.ProviderSessionID,
			Locator:           payload.Locator,
		},
		State:         state,
		Revision:      payload.Revision,
		IncarnationID: payload.IncarnationID,
		PTYID:         payload.PTYID,
		ConnectionID:  payload.ConnectionID,
		WorktreeID:    payload.WorktreeID,
		ParentPaneKey: payload.ParentPaneKey,
		Facts:         payload.Facts,
		EndedByUser:   payload.EndedByUser,
		ResumeKept:    payload.PreserveResume,
	})
	if err != nil {
		writeJSON(w, http.StatusBadRequest, HookResponse{Accepted: false, Reason: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, HookResponse{Accepted: true, Applied: applied, Revision: entry.Revision})
}

func (s *HookServer) handlePermissionHook(w http.ResponseWriter, r *http.Request, payload HookPayload) {
	holdID := strings.TrimSpace(payload.HoldID)
	if holdID == "" {
		buf := make([]byte, 8)
		_, _ = rand.Read(buf)
		holdID = fmt.Sprintf("hook-%s-%s", payload.PaneKey, hex.EncodeToString(buf))
	}
	hold, err := s.approvals.RegisterForWorker(payload.PaneKey, holdID, payload.IncarnationID)
	if err != nil {
		writeJSON(w, http.StatusConflict, HookResponse{Accepted: false, Decision: contracts.ApprovalDeny, Reason: err.Error()})
		return
	}
	if payload.PersonOnly {
		_ = hold.MarkPersonOnly()
	}

	_, _, _ = s.store.Apply(StatusUpdate{
		PaneKey:       payload.PaneKey,
		ProviderID:    payload.ProviderID,
		State:         AgentStatePermission,
		Revision:      payload.Revision,
		IncarnationID: payload.IncarnationID,
		PTYID:         payload.PTYID,
		ConnectionID:  payload.ConnectionID,
		WorktreeID:    payload.WorktreeID,
		Facts:         payload.Facts,
	})

	if s.onPermission != nil {
		s.onPermission(hold, payload)
	}

	cancelTimer := hold.StartBudgetTimerAfter(s.permissionTTL)
	defer cancelTimer()

	select {
	case verdict := <-hold.C():
		writeJSON(w, http.StatusOK, HookResponse{
			Accepted: true,
			Applied:  true,
			Decision: verdict.ToContract(),
		})
	case <-r.Context().Done():
		_ = hold.HookGone()
		writeJSON(w, http.StatusOK, HookResponse{
			Accepted: true,
			Applied:  true,
			Decision: contracts.ApprovalDeny,
			Reason:   "hook_gone",
		})
	}
}

func isPermissionEvent(event string) bool {
	switch strings.ToLower(strings.TrimSpace(event)) {
	case "permissionrequest", "permission_request":
		return true
	default:
		return false
	}
}

func isExitEvent(event string) bool {
	switch strings.ToLower(strings.TrimSpace(event)) {
	case "sessionend", "session_end", "pane_exit", "paneexit":
		return true
	default:
		return false
	}
}

func normalizeEventState(event string) AgentState {
	switch strings.ToLower(strings.TrimSpace(event)) {
	case "sessionstart", "session_start", "stop":
		return AgentStateIdle
	case "userpromptsubmit", "pretooluse", "pre_tool", "posttooluse", "post_tool", "postcompact":
		return AgentStateWorking
	case "notification", "waiting":
		return AgentStateWaiting
	case "stopfailure", "posttoolusefailure":
		return AgentStateIdle
	default:
		return AgentStateUnknown
	}
}
