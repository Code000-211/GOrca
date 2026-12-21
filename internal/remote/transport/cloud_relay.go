package transport

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/crypto/curve25519"
	"golang.org/x/crypto/nacl/secretbox"
	"golang.org/x/crypto/salsa20/salsa"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// Cloud Relay & Push close codes, domains, headers, and pacing constants matching
// upstream mobile-relay-close-codes.ts, orcad-idle-stop-signal.ts,
// relay-control-protocol.ts, relay-host-proof.ts, and relay-reconnect-pacing.ts.
const (
	CloseBadOuterCredential = 4401
	CloseHostOffline        = 4404
	ClosePeerDropped        = 4408
	CloseWrongCell          = 4409
	CloseOrcadIdleStop      = 4410
	CloseLimitExceeded      = 4429
	CloseDraining           = 4503
	CloseOrcadStopping      = 1012
	CloseOrcadStoppingText  = "orcad stopping"
	CloseE2EEDowngrade      = contracts.E2EEV2DowngradeCloseCode // 4001

	HostProofTranscriptDomain    = "orca-relay-host-proof/v1"
	HostChallengePlaintextDomain = "orca-relay-host-challenge/v1"
	ClientKeepaliveFrame         = `{"type":"keepalive"}`

	HeaderHostCapabilities   = "x-orca-host-capabilities"
	HeaderEarlyE2EEHello     = "x-orca-early-e2ee-hello"
	HeaderE2EEReady          = "x-orca-e2ee-ready"
	AssignCapabilitiesHeader = "origin-alternates-v1, front-door-auth-v1"
	ControlCapabilitiesValue = "pending-conn-details,idle-regional-rehome-v1,client-keepalive-v1,early-e2ee-hello-v1"

	RelayHostAttachDeadline    = 10 * time.Second
	HostProofClockSkew         = 30 * time.Second
	MaxHostProofChallengeWin   = 10 * time.Second
	ReconnectSpread            = 3 * time.Second
	DrainSpread                = 10 * time.Second
	AuthSpread                 = 2 * time.Second
	StableConnectionDuration   = 60 * time.Second
	DataPathRecoveryInterval   = 60 * time.Second
	ShortLivedMaxBackoffStep   = 6
	MaxRetryAfterDuration      = 5 * time.Minute
)

// Cloud relay sentinel errors.
var (
	ErrRelayDraining     = errors.New("cloud relay draining (4503)")
	ErrRelayIdleStopped  = errors.New("runtime_idle_stopped")
	ErrInvalidChallenge  = fmt.Errorf("%w: invalid relay host challenge", contracts.ErrUnauthorized)
	ErrChallengeSkew     = fmt.Errorf("%w: relay host challenge clock skew", contracts.ErrUnauthorized)
	ErrControlFenced     = fmt.Errorf("%w: relay control connection fenced", contracts.ErrInvalidState)
)

// IsOrcadIdleStopClose matches upstream isOrcadIdleStopClose.
func IsOrcadIdleStopClose(code int, reason string) bool {
	return code == CloseOrcadIdleStop || (code == CloseOrcadStopping && reason == CloseOrcadStoppingText)
}

// X25519Keypair holds a 32-byte X25519 public/private keypair for relay proofs.
type X25519Keypair struct {
	PublicKey  [32]byte
	PrivateKey [32]byte
}

// GenerateX25519Keypair generates a fresh random X25519 keypair.
func GenerateX25519Keypair() (X25519Keypair, error) {
	var kp X25519Keypair
	if _, err := rand.Read(kp.PrivateKey[:]); err != nil {
		return X25519Keypair{}, err
	}
	pub, err := curve25519.X25519(kp.PrivateKey[:], curve25519.Basepoint)
	if err != nil {
		return X25519Keypair{}, err
	}
	copy(kp.PublicKey[:], pub)
	return kp, nil
}

// DeriveRelayHostID mirrors upstream deriveRelayHostId: first 16 base64url chars of sha256(pubKey).
func DeriveRelayHostID(pubKey [32]byte) string {
	sum := sha256.Sum256(pubKey[:])
	return base64.RawURLEncoding.EncodeToString(sum[:])[:16]
}

// RelayHostHello is sent immediately after the control WebSocket opens.
type RelayHostHello struct {
	Type                string `json:"type"`
	V                   int    `json:"v"`
	RelayHostID         string `json:"relayHostId"`
	AssignmentEpoch     uint64 `json:"assignmentEpoch"`
	HostPublicKeyB64    string `json:"hostPublicKeyB64"`
	AppVersion          string `json:"appVersion"`
	PreviousGeneration  *uint64 `json:"previousGeneration,omitempty"`
	ControlResumeSecret string `json:"controlResumeSecret,omitempty"`
}

// RelayHostChallenge is sent by the cloud relay to authenticate host key ownership.
type RelayHostChallenge struct {
	Type                       string `json:"type"`
	ChallengeID                string `json:"challengeId"`
	RelayEphemeralPublicKeyB64 string `json:"relayEphemeralPublicKeyB64"`
	NonceB64                   string `json:"nonceB64"`
	CiphertextB64              string `json:"ciphertextB64"`
	ExpiresAt                  int64  `json:"expiresAt"` // unix ms
}

// RelayHostChallengeAck responds to a verified RelayHostChallenge.
type RelayHostChallengeAck struct {
	Type        string `json:"type"`
	ChallengeID string `json:"challengeId"`
	ProofB64    string `json:"proofB64"`
}

// RelayHostHelloAck confirms an authenticated control session lease.
type RelayHostHelloAck struct {
	Type                string   `json:"type"`
	V                   int      `json:"v"`
	Generation          uint64   `json:"generation"`
	ControlResumeSecret string   `json:"controlResumeSecret"`
	LeaseExpiresAt      int64    `json:"leaseExpiresAt"`
	ActiveConnIDs       []string `json:"activeConnIds"`
}

// RelayDrainMessage signals graceful evacuation to another relay origin.
type RelayDrainMessage struct {
	Type     string `json:"type"`
	GraceMs  int64  `json:"graceMs"`
	Recovery string `json:"recovery"`
}

// RelayConnOpenMessage requests a data socket attach for connId.
type RelayConnOpenMessage struct {
	Type             string `json:"type"`
	ConnID           string `json:"connId"`
	ConnTicket       string `json:"connTicket"`
	Kind             string `json:"kind"` // "invite" | "resume"
	RelayDeviceID    string `json:"relayDeviceId"`
	AttachDeadlineMs int    `json:"attachDeadlineMs"`
	E2EEHello        string `json:"e2eeHello,omitempty"`
}

// RelayHostProofContext supplies expected transcript values when opening a HostChallenge.
type RelayHostProofContext struct {
	RelayOrigin        string
	UserID             string
	ProfileID          string
	OrganizationID     string
	RelayHostID        string
	HostKeypair        X25519Keypair
	AssignmentEpoch    uint64
	PreviousGeneration *uint64
	ResumeRequested    bool
	Now                func() time.Time
}

// BuildHostProofTranscript serializes the 16 length-prefixed transcript fields
// matching upstream parseHostChallengeTranscript: u32be(len(k)) || k || u32be(len(v)) || v.
func BuildHostProofTranscript(fields [][2][]byte) []byte {
	var buf bytes.Buffer
	for _, kv := range fields {
		writeU32(&buf, uint32(len(kv[0])))
		buf.Write(kv[0])
		writeU32(&buf, uint32(len(kv[1])))
		buf.Write(kv[1])
	}
	return buf.Bytes()
}

func parseHostProofTranscript(transcript []byte) (map[string][]byte, error) {
	fields := make(map[string][]byte, 16)
	off := 0
	for off < len(transcript) {
		if off+4 > len(transcript) {
			return nil, ErrInvalidChallenge
		}
		klen := int(binary.BigEndian.Uint32(transcript[off : off+4]))
		off += 4
		if off+klen > len(transcript) {
			return nil, ErrInvalidChallenge
		}
		k := string(transcript[off : off+klen])
		off += klen
		if off+4 > len(transcript) {
			return nil, ErrInvalidChallenge
		}
		vlen := int(binary.BigEndian.Uint32(transcript[off : off+4]))
		off += 4
		if off+vlen > len(transcript) {
			return nil, ErrInvalidChallenge
		}
		if _, dup := fields[k]; dup {
			return nil, ErrInvalidChallenge
		}
		v := make([]byte, vlen)
		copy(v, transcript[off:off+vlen])
		fields[k] = v
		off += vlen
	}
	if off != len(transcript) {
		return nil, ErrInvalidChallenge
	}
	return fields, nil
}

// naclBoxPrecompute computes the Curve25519 + HSalsa20 shared key matching
// tweetnacl's nacl.box.before and golang.org/x/crypto/nacl/box.Precompute.
func naclBoxPrecompute(peerPub, priv *[32]byte) ([32]byte, error) {
	var sharedKey [32]byte
	raw, err := curve25519.X25519(priv[:], peerPub[:])
	if err != nil {
		return sharedKey, err
	}
	var rawArr [32]byte
	copy(rawArr[:], raw)
	var zeroNonce [16]byte
	salsa.HSalsa20(&sharedKey, &zeroNonce, &rawArr, &salsa.Sigma)
	return sharedKey, nil
}

func naclBoxOpen(ciphertext []byte, nonce *[24]byte, peerPub, priv *[32]byte) ([]byte, bool) {
	sharedKey, err := naclBoxPrecompute(peerPub, priv)
	if err != nil {
		return nil, false
	}
	return secretbox.Open(nil, ciphertext, nonce, &sharedKey)
}

func naclBoxSeal(plaintext []byte, nonce *[24]byte, peerPub, priv *[32]byte) ([]byte, error) {
	sharedKey, err := naclBoxPrecompute(peerPub, priv)
	if err != nil {
		return nil, err
	}
	return secretbox.Seal(nil, plaintext, nonce, &sharedKey), nil
}

// AnswerRelayHostChallenge opens the X25519 NaCl box challenge, verifies all 16
// transcript fields and clock skew window, and returns the base64 HMAC-SHA256 proof.
func AnswerRelayHostChallenge(ch RelayHostChallenge, ctx RelayHostProofContext) (string, error) {
	peerKeyBytes, err := base64.StdEncoding.DecodeString(ch.RelayEphemeralPublicKeyB64)
	if err != nil || len(peerKeyBytes) != 32 {
		return "", ErrInvalidChallenge
	}
	nonceBytes, err := base64.StdEncoding.DecodeString(ch.NonceB64)
	if err != nil || len(nonceBytes) != 24 {
		return "", ErrInvalidChallenge
	}
	ciphertext, err := base64.StdEncoding.DecodeString(ch.CiphertextB64)
	if err != nil || len(ciphertext) == 0 {
		return "", ErrInvalidChallenge
	}
	var peerKey [32]byte
	var nonce [24]byte
	copy(peerKey[:], peerKeyBytes)
	copy(nonce[:], nonceBytes)

	plaintext, ok := naclBoxOpen(ciphertext, &nonce, &peerKey, &ctx.HostKeypair.PrivateKey)
	if !ok {
		return "", ErrInvalidChallenge
	}

	domain := []byte(HostChallengePlaintextDomain + "\x00")
	if len(plaintext) < len(domain)+36 || !bytes.Equal(plaintext[:len(domain)], domain) {
		return "", ErrInvalidChallenge
	}
	tLen := int(binary.BigEndian.Uint32(plaintext[len(domain) : len(domain)+4]))
	tStart := len(domain) + 4
	sStart := tStart + tLen
	if sStart+32 != len(plaintext) {
		return "", ErrInvalidChallenge
	}
	transcript := plaintext[tStart:sStart]
	secret := plaintext[sStart:]

	fields, err := parseHostProofTranscript(transcript)
	if err != nil || len(fields) != 16 {
		return "", ErrInvalidChallenge
	}
	nowFn := ctx.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	nowMs := nowFn().UnixMilli()
	issuedAt, okI := readTranscriptU64(fields["issuedAt"])
	expiresAt, okE := readTranscriptU64(fields["expiresAt"])
	if !okI || !okE || int64(expiresAt) != ch.ExpiresAt || issuedAt > expiresAt || int64(expiresAt-issuedAt) > MaxHostProofChallengeWin.Milliseconds() {
		return "", ErrInvalidChallenge
	}

	var prevBytes []byte
	if ctx.PreviousGeneration != nil {
		prevBytes = encodeU64(*ctx.PreviousGeneration)
	}
	resumeByte := []byte{0}
	if ctx.ResumeRequested {
		resumeByte[0] = 1
	}

	checks := []struct {
		k    string
		want []byte
	}{
		{"protocol", []byte(HostProofTranscriptDomain)},
		{"version", []byte{1}},
		{"relayOrigin", []byte(ctx.RelayOrigin)},
		{"relayEphemeralPublicKey", peerKey[:]},
		{"challengeNonce", nonce[:]},
		{"challengeId", []byte(ch.ChallengeID)},
		{"userId", []byte(ctx.UserID)},
		{"profileId", []byte(ctx.ProfileID)},
		{"organizationId", []byte(ctx.OrganizationID)},
		{"relayHostId", []byte(ctx.RelayHostID)},
		{"hostPublicKey", ctx.HostKeypair.PublicKey[:]},
		{"assignmentEpoch", encodeU64(ctx.AssignmentEpoch)},
		{"previousGeneration", prevBytes},
		{"resumeRequested", resumeByte},
	}
	for _, c := range checks {
		got := fields[c.k]
		if subtle.ConstantTimeCompare(got, c.want) != 1 {
			return "", fmt.Errorf("%w: field %s mismatch", ErrInvalidChallenge, c.k)
		}
	}

	skewMs := HostProofClockSkew.Milliseconds()
	if int64(issuedAt)-skewMs > nowMs || nowMs-skewMs > ch.ExpiresAt {
		return "", ErrChallengeSkew
	}

	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(HostProofTranscriptDomain + "\x00ack\x00"))
	mac.Write(transcript)
	return base64.StdEncoding.EncodeToString(mac.Sum(nil)), nil
}

// SealHostChallengeEnvelope creates an X25519 NaCl box challenge matching AnswerRelayHostChallenge.
func SealHostChallengeEnvelope(ctx RelayHostProofContext, challengeID string, issuedAtMs, expiresAtMs int64, relayEph X25519Keypair, secret [32]byte) (RelayHostChallenge, string, error) {
	var nonce [24]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return RelayHostChallenge{}, "", err
	}
	var prevBytes []byte
	if ctx.PreviousGeneration != nil {
		prevBytes = encodeU64(*ctx.PreviousGeneration)
	}
	resumeByte := []byte{0}
	if ctx.ResumeRequested {
		resumeByte[0] = 1
	}
	transcript := BuildHostProofTranscript([][2][]byte{
		{[]byte("protocol"), []byte(HostProofTranscriptDomain)},
		{[]byte("version"), {1}},
		{[]byte("relayOrigin"), []byte(ctx.RelayOrigin)},
		{[]byte("relayEphemeralPublicKey"), relayEph.PublicKey[:]},
		{[]byte("challengeNonce"), nonce[:]},
		{[]byte("challengeId"), []byte(challengeID)},
		{[]byte("issuedAt"), encodeU64(uint64(issuedAtMs))},
		{[]byte("expiresAt"), encodeU64(uint64(expiresAtMs))},
		{[]byte("userId"), []byte(ctx.UserID)},
		{[]byte("profileId"), []byte(ctx.ProfileID)},
		{[]byte("organizationId"), []byte(ctx.OrganizationID)},
		{[]byte("relayHostId"), []byte(ctx.RelayHostID)},
		{[]byte("hostPublicKey"), ctx.HostKeypair.PublicKey[:]},
		{[]byte("assignmentEpoch"), encodeU64(ctx.AssignmentEpoch)},
		{[]byte("previousGeneration"), prevBytes},
		{[]byte("resumeRequested"), resumeByte},
	})
	var plaintext bytes.Buffer
	plaintext.WriteString(HostChallengePlaintextDomain)
	plaintext.WriteByte(0)
	writeU32(&plaintext, uint32(len(transcript)))
	plaintext.Write(transcript)
	plaintext.Write(secret[:])

	ct, err := naclBoxSeal(plaintext.Bytes(), &nonce, &ctx.HostKeypair.PublicKey, &relayEph.PrivateKey)
	if err != nil {
		return RelayHostChallenge{}, "", err
	}
	mac := hmac.New(sha256.New, secret[:])
	mac.Write([]byte(HostProofTranscriptDomain + "\x00ack\x00"))
	mac.Write(transcript)
	expectedProof := base64.StdEncoding.EncodeToString(mac.Sum(nil))

	return RelayHostChallenge{
		Type:                       "host-challenge",
		ChallengeID:                challengeID,
		RelayEphemeralPublicKeyB64: base64.StdEncoding.EncodeToString(relayEph.PublicKey[:]),
		NonceB64:                   base64.StdEncoding.EncodeToString(nonce[:]),
		CiphertextB64:              base64.StdEncoding.EncodeToString(ct),
		ExpiresAt:                  expiresAtMs,
	}, expectedProof, nil
}

func encodeU64(v uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	return b[:]
}

func readTranscriptU64(b []byte) (uint64, bool) {
	if len(b) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(b), true
}

// ReconnectPacing mirrors upstream RelayReconnectPacing backoff & jitter rules.
type ReconnectPacing struct {
	mu          sync.Mutex
	attempt     int
	connectedAt time.Time
	hasConn     bool
	lastDataRec time.Time
	now         func() time.Time
	randFloat   func() float64
}

// NewReconnectPacing constructs a ReconnectPacing scheduler.
func NewReconnectPacing() *ReconnectPacing {
	return &ReconnectPacing{now: time.Now, randFloat: mrand.Float64}
}

// MarkConnected resets stable connection timestamp.
func (p *ReconnectPacing) MarkConnected() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.connectedAt = p.now()
	p.hasConn = true
}

// NextDelay returns the reconnect delay for a close code or drain event.
func (p *ReconnectPacing) NextDelay(closeCode int, draining bool) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if p.hasConn && now.Sub(p.connectedAt) >= StableConnectionDuration {
		p.attempt = 0
	} else if p.attempt > ShortLivedMaxBackoffStep {
		p.attempt = ShortLivedMaxBackoffStep
	}
	p.attempt++

	spread := ReconnectSpread
	if draining || closeCode == CloseDraining {
		spread = DrainSpread
	} else if closeCode == CloseBadOuterCredential {
		spread = AuthSpread
	}
	base := time.Second << min(p.attempt-1, ShortLivedMaxBackoffStep)
	if base > MaxRetryAfterDuration {
		base = MaxRetryAfterDuration
	}
	jitter := time.Duration(p.randFloat() * float64(spread))
	return base + jitter
}

// AllowDataPathRecovery enforces at most one director re-assign per minute per host.
func (p *ReconnectPacing) AllowDataPathRecovery() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if !p.lastDataRec.IsZero() && now.Sub(p.lastDataRec) < DataPathRecoveryInterval {
		return false
	}
	p.lastDataRec = now
	return true
}

// RelayTokenResponse matches POST /v1/desktop/auth/relay-token.
type RelayTokenResponse struct {
	RelayToken string `json:"relayToken"`
	ExpiresAt  int64  `json:"expiresAt"`
}

// RelayAssignment matches the director assignment response.
type RelayAssignment struct {
	V                 int      `json:"v"`
	CellURL           string   `json:"cellUrl"`
	AssignmentEpoch   uint64   `json:"assignmentEpoch"`
	Lease             string   `json:"lease"`
	AlternateCellURLs []string `json:"alternateCellUrls,omitempty"`
	AuthOrigin        string   `json:"authOrigin,omitempty"`
}

// RelayHTTPError records status code and optional Retry-After backoff.
type RelayHTTPError struct {
	Operation  string
	StatusCode int
	RetryAfter time.Duration
}

func (e *RelayHTTPError) Error() string {
	return fmt.Sprintf("relay_%s_failed_%d", e.Operation, e.StatusCode)
}

// CloudRelayClient connects to cloud/apps/relay with X25519 challenge-response,
// fast-connect headers, drain (4503) & idle-stop (4410) handling, and strict
// delegation of pinnedRelayHostId, pairing revocation, and E2EE v2 latch/replay
// checks to internal/auth (T-10).
type CloudRelayClient struct {
	httpClient *http.Client
	authMgr    *auth.Manager
	pacing     *ReconnectPacing

	mu            sync.Mutex
	ws            *websocket.Conn
	pinnedHostID  string
	generation    uint64
	resumeSecret  string
	fenced        bool
	cohort        string
	onDrain       func(RelayDrainMessage)
	onIdleStop    func(code int, reason string)
	onConnOpen    func(RelayConnOpenMessage)
	writeMu       sync.Mutex
}

// CloudRelayClientOptions configures a CloudRelayClient.
type CloudRelayClientOptions struct {
	HTTPClient   *http.Client
	AuthManager  *auth.Manager
	PinnedHostID string
	OnDrain      func(RelayDrainMessage)
	OnIdleStop   func(code int, reason string)
	OnConnOpen   func(RelayConnOpenMessage)
}

// NewCloudRelayClient constructs a CloudRelayClient enforcing T-10 auth guards.
func NewCloudRelayClient(opts CloudRelayClientOptions) *CloudRelayClient {
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{
			Timeout: 15 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errors.New("redirects refused for relay credentials")
			},
		}
	}
	return &CloudRelayClient{
		httpClient:   hc,
		authMgr:      opts.AuthManager,
		pacing:       NewReconnectPacing(),
		pinnedHostID: opts.PinnedHostID,
		onDrain:      opts.OnDrain,
		onIdleStop:   opts.OnIdleStop,
		onConnOpen:   opts.OnConnOpen,
	}
}

// ExchangeRelayToken exchanges an OAuth access token for a relay token.
func (c *CloudRelayClient) ExchangeRelayToken(ctx context.Context, endpoint, accessToken string, kp X25519Keypair) (RelayTokenResponse, error) {
	hostID := DeriveRelayHostID(kp.PublicKey)
	body, _ := json.Marshal(map[string]string{
		"relayHostId":      hostID,
		"hostPublicKeyB64": base64.StdEncoding.EncodeToString(kp.PublicKey[:]),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return RelayTokenResponse{}, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return RelayTokenResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return RelayTokenResponse{}, &RelayHTTPError{
			Operation:  "token-exchange",
			StatusCode: resp.StatusCode,
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		}
	}
	var out RelayTokenResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return RelayTokenResponse{}, err
	}
	return out, nil
}

// RequestAssignment fetches a cell assignment from the relay director.
func (c *CloudRelayClient) RequestAssignment(ctx context.Context, directorURL, relayToken, relayHostID string) (RelayAssignment, error) {
	body, _ := json.Marshal(map[string]any{
		"relayHostId": relayHostID,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, directorURL, bytes.NewReader(body))
	if err != nil {
		return RelayAssignment{}, err
	}
	req.Header.Set("Authorization", "Bearer "+relayToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderHostCapabilities, AssignCapabilitiesHeader)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return RelayAssignment{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return RelayAssignment{}, &RelayHTTPError{
			Operation:  "assignment",
			StatusCode: resp.StatusCode,
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		}
	}
	var out RelayAssignment
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return RelayAssignment{}, err
	}
	return out, nil
}

// VerifyPinnedHost checks actualHostID against the pinnedRelayHostId via T-10 (internal/auth).
func (c *CloudRelayClient) VerifyPinnedHost(actualHostID string) error {
	if c.authMgr != nil {
		return c.authMgr.VerifyRelayHostID(c.pinnedHostID, actualHostID)
	}
	return auth.VerifyRelayHostID(c.pinnedHostID, actualHostID)
}

// AuthorizeE2EEV2 records a v2-authenticated peer via T-10 latch.
func (c *CloudRelayClient) AuthorizeE2EEV2(peerID string) error {
	if c.authMgr == nil {
		return nil
	}
	return c.authMgr.MarkV2Authenticated(peerID)
}

// CheckE2EEV1Allowed delegates downgrade checking to T-10 latch (fails 4001 once latched).
func (c *CloudRelayClient) CheckE2EEV1Allowed(peerID string) error {
	if c.authMgr == nil {
		return nil
	}
	return c.authMgr.AllowV1Handshake(peerID)
}

// AcceptE2EERxCounter delegates strict monotonic replay checking to T-10 latch.
func (c *CloudRelayClient) AcceptE2EERxCounter(peerID string, seq uint64) error {
	if c.authMgr == nil {
		return nil
	}
	return c.authMgr.AcceptRxCounter(peerID, seq)
}

// ConnectControlOptions configures ConnectControl.
type ConnectControlOptions struct {
	WSURL            string
	BearerToken      string
	EarlyE2EEHello   string
	AppVersion       string
	ProofContext     RelayHostProofContext
	DeviceID         string
}

// ConnectControl dials the relay control WebSocket with fast-connect headers,
// executes HostHello -> HostChallenge -> HostChallengeAck -> HostHelloAck,
// enforces pinnedRelayHostId & pairing revocation via T-10, and registers a
// post-unlock revocation close hook.
func (c *CloudRelayClient) ConnectControl(ctx context.Context, opts ConnectControlOptions) (RelayHostHelloAck, string, error) {
	if err := c.VerifyPinnedHost(opts.ProofContext.RelayHostID); err != nil {
		return RelayHostHelloAck{}, "", err
	}
	if opts.DeviceID != "" && c.authMgr != nil && c.authMgr.IsPairingRevoked(opts.DeviceID) {
		return RelayHostHelloAck{}, "", auth.ErrPairingRevoked
	}

	hdr := http.Header{}
	hdr.Set(HeaderHostCapabilities, ControlCapabilitiesValue)
	if opts.BearerToken != "" {
		hdr.Set("Authorization", "Bearer "+opts.BearerToken)
	}
	if opts.EarlyE2EEHello != "" {
		hdr.Set(HeaderEarlyE2EEHello, opts.EarlyE2EEHello)
	}

	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, resp, err := dialer.DialContext(ctx, opts.WSURL, hdr)
	if err != nil {
		return RelayHostHelloAck{}, "", err
	}
	e2eeReady := ""
	if resp != nil {
		e2eeReady = resp.Header.Get(HeaderE2EEReady)
	}

	c.mu.Lock()
	var prevGen *uint64
	if c.generation > 0 {
		g := c.generation
		prevGen = &g
	}
	resumeSecret := c.resumeSecret
	c.ws = conn
	c.fenced = false
	c.mu.Unlock()

	if opts.DeviceID != "" && c.authMgr != nil {
		// Immediately close socket outside auth.mu upon pairing revocation.
		c.authMgr.OnDeviceRevoke(opts.DeviceID, func() {
			_ = c.Close()
		})
	}

	appVer := opts.AppVersion
	if appVer == "" {
		appVer = "orcad-go/0.1.0"
	}
	hello := RelayHostHello{
		Type:                "host-hello",
		V:                   1,
		RelayHostID:         opts.ProofContext.RelayHostID,
		AssignmentEpoch:     opts.ProofContext.AssignmentEpoch,
		HostPublicKeyB64:    base64.StdEncoding.EncodeToString(opts.ProofContext.HostKeypair.PublicKey[:]),
		AppVersion:          appVer,
		PreviousGeneration:  prevGen,
		ControlResumeSecret: resumeSecret,
	}
	if err := c.writeJSON(hello); err != nil {
		_ = conn.Close()
		return RelayHostHelloAck{}, e2eeReady, err
	}

	// Read challenge -> answer -> read host-hello-ack.
	for {
		if deadline, ok := ctx.Deadline(); ok {
			_ = conn.SetReadDeadline(deadline)
		}
		_, raw, err := conn.ReadMessage()
		if err != nil {
			_ = conn.Close()
			return RelayHostHelloAck{}, e2eeReady, classifyCloseErr(err)
		}
		var env struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			continue
		}
		switch env.Type {
		case "host-challenge":
			var ch RelayHostChallenge
			if err := json.Unmarshal(raw, &ch); err != nil {
				_ = conn.Close()
				return RelayHostHelloAck{}, e2eeReady, ErrInvalidChallenge
			}
			proof, err := AnswerRelayHostChallenge(ch, opts.ProofContext)
			if err != nil {
				_ = conn.Close()
				return RelayHostHelloAck{}, e2eeReady, err
			}
			ack := RelayHostChallengeAck{
				Type:        "host-challenge-ack",
				ChallengeID: ch.ChallengeID,
				ProofB64:    proof,
			}
			if err := c.writeJSON(ack); err != nil {
				_ = conn.Close()
				return RelayHostHelloAck{}, e2eeReady, err
			}
		case "host-hello-ack":
			var ack RelayHostHelloAck
			if err := json.Unmarshal(raw, &ack); err != nil {
				_ = conn.Close()
				return RelayHostHelloAck{}, e2eeReady, err
			}
			c.mu.Lock()
			c.generation = ack.Generation
			c.resumeSecret = ack.ControlResumeSecret
			c.mu.Unlock()
			c.pacing.MarkConnected()
			_ = conn.SetReadDeadline(time.Time{})
			return ack, e2eeReady, nil
		case "drain":
			var d RelayDrainMessage
			_ = json.Unmarshal(raw, &d)
			if c.onDrain != nil {
				c.onDrain(d)
			}
			_ = conn.Close()
			return RelayHostHelloAck{}, e2eeReady, ErrRelayDraining
		}
	}
}

// RunControlLoop pumps control messages (ping, keepalive-offer, drain, conn-open,
// cohort/fence) until ctx is cancelled or the server closes the connection.
func (c *CloudRelayClient) RunControlLoop(ctx context.Context) error {
	c.mu.Lock()
	conn := c.ws
	c.mu.Unlock()
	if conn == nil {
		return contracts.ErrUnavailable
	}
	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			cerr := classifyCloseErr(err)
			var wsErr *websocket.CloseError
			if errors.As(err, &wsErr) && IsOrcadIdleStopClose(wsErr.Code, wsErr.Text) {
				if c.onIdleStop != nil {
					c.onIdleStop(wsErr.Code, wsErr.Text)
				}
			}
			return cerr
		}
		var env struct {
			Type   string `json:"type"`
			T      int64  `json:"t"`
			Cohort string `json:"cohort"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			continue
		}
		switch env.Type {
		case "ping":
			_ = c.writeJSON(map[string]any{"type": "pong", "t": env.T})
		case "keepalive-offer":
			_ = c.writeRawText(ClientKeepaliveFrame)
		case "drain":
			var d RelayDrainMessage
			_ = json.Unmarshal(raw, &d)
			if c.onDrain != nil {
				c.onDrain(d)
			}
			_ = conn.Close()
			return ErrRelayDraining
		case "conn-open":
			var openMsg RelayConnOpenMessage
			if err := json.Unmarshal(raw, &openMsg); err == nil && c.onConnOpen != nil {
				c.onConnOpen(openMsg)
			}
		case "cohort":
			c.mu.Lock()
			c.cohort = env.Cohort
			c.mu.Unlock()
		case "fence":
			c.mu.Lock()
			c.fenced = true
			c.mu.Unlock()
			_ = conn.Close()
			return ErrControlFenced
		}
	}
}

// Cohort returns the current relay cohort label assigned to this host.
func (c *CloudRelayClient) Cohort() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cohort
}

// Pacing returns the reconnect pacing scheduler.
func (c *CloudRelayClient) Pacing() *ReconnectPacing { return c.pacing }

// Close terminates the active control WebSocket.
func (c *CloudRelayClient) Close() error {
	c.mu.Lock()
	conn := c.ws
	c.ws = nil
	c.mu.Unlock()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

func (c *CloudRelayClient) writeJSON(v any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.mu.Lock()
	conn := c.ws
	c.mu.Unlock()
	if conn == nil {
		return ErrRelayClosed
	}
	return conn.WriteJSON(v)
}

func (c *CloudRelayClient) writeRawText(msg string) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.mu.Lock()
	conn := c.ws
	c.mu.Unlock()
	if conn == nil {
		return ErrRelayClosed
	}
	return conn.WriteMessage(websocket.TextMessage, []byte(msg))
}

func classifyCloseErr(err error) error {
	var wsErr *websocket.CloseError
	if errors.As(err, &wsErr) {
		if wsErr.Code == CloseDraining {
			return ErrRelayDraining
		}
		if IsOrcadIdleStopClose(wsErr.Code, wsErr.Text) {
			return ErrRelayIdleStopped
		}
		if wsErr.Code == CloseE2EEDowngrade {
			return auth.ErrDowngradeRejected4001
		}
	}
	return err
}

func parseRetryAfter(val string) time.Duration {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0
	}
	if secs, err := strconv.Atoi(val); err == nil && secs > 0 {
		d := time.Duration(secs) * time.Second
		if d > MaxRetryAfterDuration {
			return MaxRetryAfterDuration
		}
		return d
	}
	return 0
}

// PushDeviceRegistration matches cloud/apps/push POST /v1/devices.
type PushDeviceRegistration struct {
	RegistrationID string `json:"registrationId,omitempty"`
	Platform       string `json:"platform"`
	Token          string `json:"token"`
	DeviceID       string `json:"deviceId,omitempty"`
}

// PushSendRequest matches cloud/apps/push POST /v1/send.
type PushSendRequest struct {
	RegistrationID string            `json:"registrationId,omitempty"`
	Title          string            `json:"title"`
	Body           string            `json:"body"`
	Data           map[string]string `json:"data,omitempty"`
}

// PushClient talks to cloud/apps/push HTTP endpoints (/v1/host/challenge,
// /v1/host/session, /v1/devices, /v1/send).
type PushClient struct {
	baseURL    string
	httpClient *http.Client
}

// NewPushClient constructs a PushClient targeting baseURL.
func NewPushClient(baseURL string, hc *http.Client) *PushClient {
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	return &PushClient{baseURL: strings.TrimRight(baseURL, "/"), httpClient: hc}
}

// RegisterDevice calls POST /v1/devices.
func (p *PushClient) RegisterDevice(ctx context.Context, bearerToken string, reg PushDeviceRegistration) (PushDeviceRegistration, error) {
	var out PushDeviceRegistration
	if err := p.doJSON(ctx, http.MethodPost, "/v1/devices", bearerToken, reg, &out); err != nil {
		return PushDeviceRegistration{}, err
	}
	return out, nil
}

// ListDevices calls GET /v1/devices.
func (p *PushClient) ListDevices(ctx context.Context, bearerToken string) ([]PushDeviceRegistration, error) {
	var out []PushDeviceRegistration
	if err := p.doJSON(ctx, http.MethodGet, "/v1/devices", bearerToken, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// DeleteDevice calls DELETE /v1/devices/{registrationId}.
func (p *PushClient) DeleteDevice(ctx context.Context, bearerToken, registrationID string) error {
	return p.doJSON(ctx, http.MethodDelete, "/v1/devices/"+url.PathEscape(registrationID), bearerToken, nil, nil)
}

// SendNotification calls POST /v1/send.
func (p *PushClient) SendNotification(ctx context.Context, bearerToken string, req PushSendRequest) error {
	return p.doJSON(ctx, http.MethodPost, "/v1/send", bearerToken, req, nil)
}

func (p *PushClient) doJSON(ctx context.Context, method, path, bearer string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, p.baseURL+path, body)
	if err != nil {
		return err
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("push %s %s failed: HTTP %d", method, path, resp.StatusCode)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}
