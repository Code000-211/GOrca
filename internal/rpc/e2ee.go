package rpc

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"sync"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"golang.org/x/crypto/curve25519"
	"golang.org/x/crypto/nacl/secretbox"
	"golang.org/x/crypto/salsa20/salsa"
)

// E2EE v2 protocol constants matching upstream mobile-e2ee-v2-contract.ts,
// mobile-e2ee-v2-framing.ts, paired-e2ee-v2-key-schedule.ts, and e2ee-channel.ts.
const (
	MobileE2EEV2Protocol          = "orca-mobile-e2ee"
	MobileE2EEV2TranscriptDomain  = "orca-mobile-e2ee/v2/transcript"
	E2EEV2DowngradeCloseCode      = contracts.E2EEV2DowngradeCloseCode // 4001
	E2EEV2DecryptErrorCloseCode   = 4003
	E2EEV2HandshakeTimeoutCode    = 4002
	E2EEV2OutboundBudgetCloseCode = 1013

	E2EEV2CipherXSalsa20Poly1305 = "xsalsa20-poly1305"
	E2EEV2CipherAES256GCM        = "aes-256-gcm"

	E2EEV2TransportDirect = "direct"
	E2EEV2TransportRelay  = "relay"

	E2EEV2DirectionMobileToDesktop = "mobile-to-desktop"
	E2EEV2DirectionDesktopToMobile = "desktop-to-mobile"

	E2EEV2PayloadText   = "text"
	E2EEV2PayloadBinary = "binary"

	MaxE2EEV2OutboundJSONBytes        = 4 * 1024 * 1024
	MaxE2EEV2FrameOverheadBytes       = 82
	MaxE2EEV2OutboundBinaryFrameBytes = 8 * 1024 * 1024
	MaxConsecutiveDecryptFailures     = 5

	e2eeKeyLength       = 32
	e2eeNonceLength     = 24
	e2eeAESGCMIVLength  = 12
	e2eeAESGCMTagLength = 16
	e2eeSessionIDLength = 32
	e2eeHeaderLength    = e2eeSessionIDLength + 1 + 1 + 8 // 42 bytes
	e2eeFrameVersion    = 2
	maxLatchKeyLen      = 128 // matches internal/auth maxHostKeyLength

	e2eeV2SaltLabel = "orca-mobile-e2ee/v2/salt\x00"
	e2eeV2InfoLabel = "orca-mobile-e2ee/v2/session\x00"
)

var (
	// ErrE2EEDecryptFailed indicates AEAD/secretbox authentication or framing failure.
	ErrE2EEDecryptFailed = errors.New("e2ee_decrypt_failed")
	// ErrE2EEUnexpectedCounter indicates an out-of-order future frame counter.
	ErrE2EEUnexpectedCounter = errors.New("e2ee_unexpected_counter")
	// ErrE2EEInvalidHandshake indicates malformed or mismatched v2 handshake payloads.
	ErrE2EEInvalidHandshake = fmt.Errorf("%w: invalid e2ee v2 handshake", contracts.ErrInvalidParams)

	base64URL16Pattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16}$`)
)

// KeyPair holds an X25519 keypair compatible with tweetnacl box.keyPair.
type KeyPair struct {
	PublicKey [32]byte
	SecretKey [32]byte
}

// GenerateKeyPair generates a random X25519 keypair.
func GenerateKeyPair() (KeyPair, error) {
	var kp KeyPair
	if _, err := rand.Read(kp.SecretKey[:]); err != nil {
		return KeyPair{}, fmt.Errorf("generate x25519 secret key: %w", err)
	}
	pub, err := PublicKeyFromSecret(kp.SecretKey)
	if err != nil {
		return KeyPair{}, err
	}
	kp.PublicKey = pub
	return kp, nil
}

// PublicKeyFromSecret derives the X25519 public key corresponding to secret.
func PublicKeyFromSecret(secret [32]byte) ([32]byte, error) {
	raw, err := curve25519.X25519(secret[:], curve25519.Basepoint)
	if err != nil {
		return [32]byte{}, fmt.Errorf("derive x25519 public key: %w", err)
	}
	var pub [32]byte
	copy(pub[:], raw)
	return pub, nil
}

// DeriveSharedKey matches tweetnacl nacl.box.before(peerPublicKey, ourSecretKey):
// X25519 scalar multiplication followed by HSalsa20 with a zero 16-byte nonce and Sigma.
func DeriveSharedKey(ourSecret, peerPublic [32]byte) ([32]byte, error) {
	raw, err := curve25519.X25519(ourSecret[:], peerPublic[:])
	if err != nil {
		return [32]byte{}, fmt.Errorf("x25519 shared secret failed: %w", err)
	}
	var rawArr [32]byte
	copy(rawArr[:], raw)
	var zeros [16]byte
	var shared [32]byte
	salsa.HSalsa20(&shared, &zeros, &rawArr, &salsa.Sigma)
	clear(rawArr[:])
	return shared, nil
}

// CheckCounterOverflow guards against uint64 wrap-around before incrementing
// or converting a 0-based wire counter to auth.CipherSession's 1-based sequence.
func CheckCounterOverflow(counter uint64) error {
	if counter >= auth.MaxE2EECounter {
		return auth.ErrCounterOverflow
	}
	return nil
}

// E2EEV2Context binds a handshake to its transport kind and optional relayHostId.
type E2EEV2Context struct {
	Protocol    string `json:"protocol"`
	Initiator   string `json:"initiator"`
	Responder   string `json:"responder"`
	Transport   string `json:"transport"`
	RelayHostID string `json:"relayHostId,omitempty"`
}

// DirectE2EEV2Context returns the canonical direct-LAN E2EE v2 context.
func DirectE2EEV2Context() E2EEV2Context {
	return E2EEV2Context{
		Protocol:  MobileE2EEV2Protocol,
		Initiator: "mobile",
		Responder: "desktop",
		Transport: E2EEV2TransportDirect,
	}
}

// E2EEV2Capabilities carries the initiator's framing, payload-kind, and cipher offers.
type E2EEV2Capabilities struct {
	Framing      []int    `json:"framing"`
	PayloadKinds []string `json:"payloadKinds"`
	Ciphers      []string `json:"ciphers,omitempty"`
}

// E2EEV2Selection carries the responder's selected framing, payload kinds, and cipher.
type E2EEV2Selection struct {
	Framing      int      `json:"framing"`
	PayloadKinds []string `json:"payloadKinds"`
	Cipher       string   `json:"cipher,omitempty"`
}

// E2EEV2Hello is the initiator's plaintext v2 handshake message.
type E2EEV2Hello struct {
	Type               string             `json:"type"`
	V                  int                `json:"v"`
	ClientPublicKeyB64 string             `json:"clientPublicKeyB64"`
	ClientNonceB64     string             `json:"clientNonceB64"`
	Capabilities       E2EEV2Capabilities `json:"capabilities"`
	Context            E2EEV2Context      `json:"context"`
}

// E2EEV2Ready is the responder's plaintext v2 handshake reply.
type E2EEV2Ready struct {
	Type                string          `json:"type"`
	V                   int             `json:"v"`
	DesktopPublicKeyB64 string          `json:"desktopPublicKeyB64"`
	ClientNonceB64      string          `json:"clientNonceB64"`
	DesktopNonceB64     string          `json:"desktopNonceB64"`
	Selection           E2EEV2Selection `json:"selection"`
	Context             E2EEV2Context   `json:"context"`
}

// MarshalJSON emits {"type":"e2ee_ready"} for legacy v1 handshakes (V == 0)
// matching upstream E2EEChannel.handleHello, and the full v2 payload otherwise.
func (r E2EEV2Ready) MarshalJSON() ([]byte, error) {
	if r.V == 0 && r.Type == "e2ee_ready" {
		return json.Marshal(struct {
			Type string `json:"type"`
		}{Type: r.Type})
	}
	type alias E2EEV2Ready
	return json.Marshal(alias(r))
}

// E2EEV2Handshake holds validated handshake messages and decoded 32-byte material.
type E2EEV2Handshake struct {
	Hello            E2EEV2Hello
	Ready            E2EEV2Ready
	ClientPublicKey  [32]byte
	DesktopPublicKey [32]byte
	ClientNonce      [32]byte
	DesktopNonce     [32]byte
}

// V2KeySchedule holds derived per-direction 256-bit keys, sessionId, and transcript SHA-256.
type V2KeySchedule struct {
	MobileToDesktopKey [32]byte
	DesktopToMobileKey [32]byte
	SessionID          [32]byte
	TranscriptHash     [32]byte
}

// ValidateV2Handshake validates hello and ready against upstream mobile-e2ee-v2-contract.ts.
func ValidateV2Handshake(hello E2EEV2Hello, ready E2EEV2Ready) (E2EEV2Handshake, error) {
	if hello.Type != "e2ee_hello" || hello.V != 2 {
		return E2EEV2Handshake{}, fmt.Errorf("%w: invalid hello type or version", ErrE2EEInvalidHandshake)
	}
	if ready.Type != "e2ee_ready" || ready.V != 2 {
		return E2EEV2Handshake{}, fmt.Errorf("%w: invalid ready type or version", ErrE2EEInvalidHandshake)
	}
	if !validateContext(hello.Context) || !validateContext(ready.Context) || hello.Context != ready.Context {
		return E2EEV2Handshake{}, fmt.Errorf("%w: invalid or mismatched context", ErrE2EEInvalidHandshake)
	}
	if err := validateCapabilities(hello.Capabilities); err != nil {
		return E2EEV2Handshake{}, err
	}
	if err := validateSelection(hello.Capabilities, ready.Selection); err != nil {
		return E2EEV2Handshake{}, err
	}
	if ready.ClientNonceB64 != hello.ClientNonceB64 {
		return E2EEV2Handshake{}, fmt.Errorf("%w: client nonce echo mismatch", ErrE2EEInvalidHandshake)
	}
	clientPub, err := decodeCanonicalBase64Fixed32(hello.ClientPublicKeyB64)
	if err != nil {
		return E2EEV2Handshake{}, fmt.Errorf("%w: invalid clientPublicKeyB64", ErrE2EEInvalidHandshake)
	}
	desktopPub, err := decodeCanonicalBase64Fixed32(ready.DesktopPublicKeyB64)
	if err != nil {
		return E2EEV2Handshake{}, fmt.Errorf("%w: invalid desktopPublicKeyB64", ErrE2EEInvalidHandshake)
	}
	clientNonce, err := decodeCanonicalBase64Fixed32(hello.ClientNonceB64)
	if err != nil {
		return E2EEV2Handshake{}, fmt.Errorf("%w: invalid clientNonceB64", ErrE2EEInvalidHandshake)
	}
	desktopNonce, err := decodeCanonicalBase64Fixed32(ready.DesktopNonceB64)
	if err != nil {
		return E2EEV2Handshake{}, fmt.Errorf("%w: invalid desktopNonceB64", ErrE2EEInvalidHandshake)
	}
	return E2EEV2Handshake{
		Hello:            hello,
		Ready:            ready,
		ClientPublicKey:  clientPub,
		DesktopPublicKey: desktopPub,
		ClientNonce:      clientNonce,
		DesktopNonce:     desktopNonce,
	}, nil
}

// EncodeV2Transcript produces the exact length-prefixed transcript byte sequence
// matching upstream encodeMobileE2EEV2Transcript.
func EncodeV2Transcript(h E2EEV2Handshake) []byte {
	var buf bytes.Buffer
	writeField := func(name string, val []byte) {
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(name)))
		buf.Write(lenBuf[:])
		buf.WriteString(name)
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(val)))
		buf.Write(lenBuf[:])
		buf.Write(val)
	}
	writeUint32 := func(v uint32) []byte {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], v)
		return b[:]
	}
	encodeNumList := func(vals []int) []byte {
		var b bytes.Buffer
		b.Write(writeUint32(uint32(len(vals))))
		for _, v := range vals {
			b.Write(writeUint32(uint32(v)))
		}
		return b.Bytes()
	}
	encodeStrList := func(vals []string) []byte {
		var b bytes.Buffer
		b.Write(writeUint32(uint32(len(vals))))
		for _, s := range vals {
			b.Write(writeUint32(uint32(len(s))))
			b.WriteString(s)
		}
		return b.Bytes()
	}
	writeCtx := func(prefix string, ctx E2EEV2Context) {
		writeField(prefix+".context.protocol", []byte(ctx.Protocol))
		writeField(prefix+".context.initiator", []byte(ctx.Initiator))
		writeField(prefix+".context.responder", []byte(ctx.Responder))
		writeField(prefix+".context.transport", []byte(ctx.Transport))
		writeField(prefix+".context.relay-host-id", []byte(ctx.RelayHostID))
	}

	writeField("domain", []byte(MobileE2EEV2TranscriptDomain))
	writeField("mobile-to-desktop.type", []byte(h.Hello.Type))
	writeField("mobile-to-desktop.version", writeUint32(uint32(h.Hello.V)))
	writeField("mobile-to-desktop.client-public-key", h.ClientPublicKey[:])
	writeField("mobile-to-desktop.client-nonce", h.ClientNonce[:])
	writeField("mobile-to-desktop.capabilities.framing", encodeNumList(h.Hello.Capabilities.Framing))
	writeField("mobile-to-desktop.capabilities.payload-kinds", encodeStrList(h.Hello.Capabilities.PayloadKinds))
	if h.Hello.Capabilities.Ciphers != nil {
		writeField("mobile-to-desktop.capabilities.ciphers", encodeStrList(h.Hello.Capabilities.Ciphers))
	}
	writeCtx("mobile-to-desktop", h.Hello.Context)

	writeField("desktop-to-mobile.type", []byte(h.Ready.Type))
	writeField("desktop-to-mobile.version", writeUint32(uint32(h.Ready.V)))
	writeField("desktop-to-mobile.desktop-public-key", h.DesktopPublicKey[:])
	writeField("desktop-to-mobile.client-nonce-echo", h.ClientNonce[:])
	writeField("desktop-to-mobile.desktop-nonce", h.DesktopNonce[:])
	writeField("desktop-to-mobile.selection.framing", writeUint32(uint32(h.Ready.Selection.Framing)))
	writeField("desktop-to-mobile.selection.payload-kinds", encodeStrList(h.Ready.Selection.PayloadKinds))
	if h.Ready.Selection.Cipher != "" {
		writeField("desktop-to-mobile.selection.cipher", []byte(h.Ready.Selection.Cipher))
	}
	writeCtx("desktop-to-mobile", h.Ready.Context)

	return buf.Bytes()
}

// DeriveV2KeySchedule matches upstream derivePairedE2EEV2KeySchedule via HKDF-SHA256.
func DeriveV2KeySchedule(sharedSecret [32]byte, transcript, clientNonce, desktopNonce []byte) (V2KeySchedule, error) {
	if len(clientNonce) != 32 || len(desktopNonce) != 32 {
		return V2KeySchedule{}, fmt.Errorf("%w: nonces must be 32 bytes", contracts.ErrInvalidParams)
	}
	transcriptHash := sha256.Sum256(transcript)

	saltHash := sha256.New()
	saltHash.Write([]byte(e2eeV2SaltLabel))
	saltHash.Write(clientNonce)
	saltHash.Write(desktopNonce)
	salt := saltHash.Sum(nil)

	info := make([]byte, 0, len(e2eeV2InfoLabel)+len(transcriptHash))
	info = append(info, e2eeV2InfoLabel...)
	info = append(info, transcriptHash[:]...)

	expanded, err := hkdfSHA256(sharedSecret[:], salt, info, 96)
	if err != nil {
		return V2KeySchedule{}, err
	}
	var sched V2KeySchedule
	copy(sched.MobileToDesktopKey[:], expanded[0:32])
	copy(sched.DesktopToMobileKey[:], expanded[32:64])
	copy(sched.SessionID[:], expanded[64:96])
	sched.TranscriptHash = transcriptHash
	clear(expanded)
	return sched, nil
}

// hkdfSHA256 implements RFC 5869 HKDF with SHA-256 using Go's standard library.
func hkdfSHA256(ikm, salt, info []byte, length int) ([]byte, error) {
	if length <= 0 || length > 255*sha256.Size {
		return nil, fmt.Errorf("hkdf invalid output length %d", length)
	}
	if len(salt) == 0 {
		salt = make([]byte, sha256.Size)
	}
	prkMAC := hmac.New(sha256.New, salt)
	prkMAC.Write(ikm)
	prk := prkMAC.Sum(nil)

	okm := make([]byte, 0, length)
	var prev []byte
	for counter := byte(1); len(okm) < length; counter++ {
		mac := hmac.New(sha256.New, prk)
		mac.Write(prev)
		mac.Write(info)
		mac.Write([]byte{counter})
		prev = mac.Sum(nil)
		need := min(len(prev), length-len(okm))
		okm = append(okm, prev[:need]...)
	}
	clear(prk)
	return okm, nil
}

// SealV2Frame seals payload under the selected v2 cipher matching upstream wire layouts:
//   - xsalsa20-poly1305: [24-byte nonce][secretbox(42-byte header || payload)]
//   - aes-256-gcm:       [12-byte iv][16-byte tag][ciphertext] (AAD = 42-byte header)
func SealV2Frame(payload []byte, key, sessionID [32]byte, direction, payloadKind, cipherName string, counter uint64) ([]byte, error) {
	dirByte, err := directionByte(direction)
	if err != nil {
		return nil, err
	}
	kindByte, err := payloadKindByte(payloadKind)
	if err != nil {
		return nil, err
	}
	header := encodeV2Header(sessionID, dirByte, kindByte, counter)
	switch cipherName {
	case "", E2EEV2CipherXSalsa20Poly1305:
		nonce := encodeV2Nonce(sessionID, dirByte, kindByte, counter)
		plaintext := make([]byte, e2eeHeaderLength+len(payload))
		copy(plaintext[:e2eeHeaderLength], header[:])
		copy(plaintext[e2eeHeaderLength:], payload)
		out := make([]byte, e2eeNonceLength, e2eeNonceLength+len(plaintext)+secretbox.Overhead)
		copy(out[:e2eeNonceLength], nonce[:])
		out = secretbox.Seal(out, plaintext, &nonce, &key)
		return out, nil
	case E2EEV2CipherAES256GCM:
		iv := encodeV2AESGCMIV(sessionID, dirByte, kindByte, counter)
		block, err := aes.NewCipher(key[:])
		if err != nil {
			return nil, err
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, err
		}
		sealed := aead.Seal(nil, iv[:], payload, header[:])
		tagOffset := len(sealed) - e2eeAESGCMTagLength
		out := make([]byte, e2eeAESGCMIVLength+e2eeAESGCMTagLength+tagOffset)
		copy(out[:e2eeAESGCMIVLength], iv[:])
		copy(out[e2eeAESGCMIVLength:e2eeAESGCMIVLength+e2eeAESGCMTagLength], sealed[tagOffset:])
		copy(out[e2eeAESGCMIVLength+e2eeAESGCMTagLength:], sealed[:tagOffset])
		return out, nil
	default:
		return nil, fmt.Errorf("%w: unsupported cipher %q", contracts.ErrInvalidParams, cipherName)
	}
}

// OpenV2Frame opens and authenticates a v2 frame against expectedCounter, failing closed on any mismatch.
func OpenV2Frame(frame []byte, key, sessionID [32]byte, direction, payloadKind, cipherName string, expectedCounter uint64) ([]byte, error) {
	dirByte, err := directionByte(direction)
	if err != nil {
		return nil, err
	}
	kindByte, err := payloadKindByte(payloadKind)
	if err != nil {
		return nil, err
	}
	header := encodeV2Header(sessionID, dirByte, kindByte, expectedCounter)
	switch cipherName {
	case "", E2EEV2CipherXSalsa20Poly1305:
		if len(frame) < e2eeNonceLength+secretbox.Overhead+e2eeHeaderLength {
			return nil, ErrE2EEDecryptFailed
		}
		nonce := encodeV2Nonce(sessionID, dirByte, kindByte, expectedCounter)
		if subtle.ConstantTimeCompare(frame[:e2eeNonceLength], nonce[:]) != 1 {
			return nil, ErrE2EEDecryptFailed
		}
		plaintext, ok := secretbox.Open(nil, frame[e2eeNonceLength:], &nonce, &key)
		if !ok || len(plaintext) < e2eeHeaderLength {
			return nil, ErrE2EEDecryptFailed
		}
		if subtle.ConstantTimeCompare(plaintext[:e2eeHeaderLength], header[:]) != 1 {
			return nil, ErrE2EEDecryptFailed
		}
		return plaintext[e2eeHeaderLength:], nil
	case E2EEV2CipherAES256GCM:
		if len(frame) < e2eeAESGCMIVLength+e2eeAESGCMTagLength {
			return nil, ErrE2EEDecryptFailed
		}
		iv := encodeV2AESGCMIV(sessionID, dirByte, kindByte, expectedCounter)
		if subtle.ConstantTimeCompare(frame[:e2eeAESGCMIVLength], iv[:]) != 1 {
			return nil, ErrE2EEDecryptFailed
		}
		block, err := aes.NewCipher(key[:])
		if err != nil {
			return nil, err
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, err
		}
		ctLen := len(frame) - e2eeAESGCMIVLength - e2eeAESGCMTagLength
		combined := make([]byte, ctLen+e2eeAESGCMTagLength)
		copy(combined[:ctLen], frame[e2eeAESGCMIVLength+e2eeAESGCMTagLength:])
		copy(combined[ctLen:], frame[e2eeAESGCMIVLength:e2eeAESGCMIVLength+e2eeAESGCMTagLength])
		plaintext, err := aead.Open(nil, iv[:], combined, header[:])
		if err != nil {
			return nil, ErrE2EEDecryptFailed
		}
		return plaintext, nil
	default:
		return nil, fmt.Errorf("%w: unsupported cipher %q", contracts.ErrInvalidParams, cipherName)
	}
}

// V2Session wraps a single authenticated E2EE v2 connection with strict monotonic
// 64-bit tx/rx counters backed by internal/auth.CipherSession and optional
// delegation to contracts.E2EEHostLatch for persistent anti-downgrade latching
// and inbound replay checks.
type V2Session struct {
	txMu sync.Mutex
	rxMu sync.Mutex

	sendKey    [32]byte
	recvKey    [32]byte
	sessionID  [32]byte
	sendDir    string
	recvDir    string
	cipherName string
	transcript [32]byte
	legacy     bool

	txCounters *auth.CipherSession
	rxCounters *auth.CipherSession
	latch      contracts.E2EEHostLatch
	rxLatchKey string
}

// IsLegacy reports whether this session uses legacy v1 NaCl box framing.
func (s *V2Session) IsLegacy() bool {
	return s.legacy
}

// TranscriptHashB64 returns the base64-encoded SHA-256 of the v2 handshake transcript.
func (s *V2Session) TranscriptHashB64() string {
	return base64.StdEncoding.EncodeToString(s.transcript[:])
}

// Cipher returns the negotiated cipher name.
func (s *V2Session) Cipher() string {
	return s.cipherName
}

// SessionID returns the derived 32-byte session identifier.
func (s *V2Session) SessionID() [32]byte {
	return s.sessionID
}

// RxLatchKey returns the session-scoped peer key registered with
// HostLatch.AcceptRxCounter so teardown can release ephemeral replay state.
func (s *V2Session) RxLatchKey() string {
	return s.rxLatchKey
}

// MarkAuthenticated permanently latches peerID to E2EE v2 via the delegated
// internal/auth HostLatch. Legacy v1 sessions intentionally do not latch v2.
func (s *V2Session) MarkAuthenticated(peerID string) error {
	if s.legacy || s.latch == nil {
		return nil
	}
	return s.latch.MarkV2Authenticated(peerID)
}

// SealText encrypts a UTF-8 text payload and returns canonical standard base64.
func (s *V2Session) SealText(plaintext string) (string, error) {
	if len(plaintext) > MaxE2EEV2OutboundJSONBytes {
		return "", fmt.Errorf("%w: e2ee text frame exceeds %d bytes", contracts.ErrMessageTooLarge, MaxE2EEV2OutboundJSONBytes)
	}
	if s.legacy {
		sealed, err := sealLegacyBytes([]byte(plaintext), s.sendKey)
		if err != nil {
			return "", err
		}
		return base64.StdEncoding.EncodeToString(sealed), nil
	}
	sealed, err := s.seal([]byte(plaintext), E2EEV2PayloadText)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(sealed), nil
}

// SealBinary encrypts a binary payload and returns raw sealed wire bytes.
func (s *V2Session) SealBinary(payload []byte) ([]byte, error) {
	if s.legacy {
		if len(payload)+e2eeNonceLength+secretbox.Overhead > MaxE2EEV2OutboundBinaryFrameBytes {
			return nil, fmt.Errorf("%w: e2ee binary frame exceeds %d bytes", contracts.ErrMessageTooLarge, MaxE2EEV2OutboundBinaryFrameBytes)
		}
		return sealLegacyBytes(payload, s.sendKey)
	}
	if len(payload)+MaxE2EEV2FrameOverheadBytes > MaxE2EEV2OutboundBinaryFrameBytes {
		return nil, fmt.Errorf("%w: e2ee binary frame exceeds %d bytes", contracts.ErrMessageTooLarge, MaxE2EEV2OutboundBinaryFrameBytes)
	}
	return s.seal(payload, E2EEV2PayloadBinary)
}

// OpenText decodes canonical base64 and decrypts a text frame, enforcing strict replay protection for v2.
func (s *V2Session) OpenText(frameB64 string) (string, error) {
	if s.legacy {
		maxChars := ((MaxE2EEV2OutboundJSONBytes + e2eeNonceLength + secretbox.Overhead + 2) / 3) * 4
		frame, err := decodeCanonicalBase64Bounded(frameB64, maxChars)
		if err != nil {
			return "", ErrE2EEDecryptFailed
		}
		plaintext, err := openLegacyBytes(frame, s.recvKey)
		if err != nil {
			return "", err
		}
		return string(plaintext), nil
	}
	maxChars := ((MaxE2EEV2OutboundJSONBytes + MaxE2EEV2FrameOverheadBytes + 2) / 3) * 4
	frame, err := decodeCanonicalBase64Bounded(frameB64, maxChars)
	if err != nil {
		return "", ErrE2EEDecryptFailed
	}
	plaintext, err := s.open(frame, E2EEV2PayloadText)
	if err != nil {
		return "", err
	}
	return string(plaintext), nil
}

// OpenBinary decrypts a binary frame, enforcing strict replay protection for v2.
func (s *V2Session) OpenBinary(frame []byte) ([]byte, error) {
	if s.legacy {
		return openLegacyBytes(frame, s.recvKey)
	}
	return s.open(frame, E2EEV2PayloadBinary)
}

func sealLegacyBytes(payload []byte, sharedKey [32]byte) ([]byte, error) {
	var nonce [e2eeNonceLength]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	out := make([]byte, e2eeNonceLength, e2eeNonceLength+len(payload)+secretbox.Overhead)
	copy(out[:e2eeNonceLength], nonce[:])
	return secretbox.Seal(out, payload, &nonce, &sharedKey), nil
}

func openLegacyBytes(frame []byte, sharedKey [32]byte) ([]byte, error) {
	if len(frame) < e2eeNonceLength+secretbox.Overhead {
		return nil, ErrE2EEDecryptFailed
	}
	var nonce [e2eeNonceLength]byte
	copy(nonce[:], frame[:e2eeNonceLength])
	plaintext, ok := secretbox.Open(nil, frame[e2eeNonceLength:], &nonce, &sharedKey)
	if !ok {
		return nil, ErrE2EEDecryptFailed
	}
	return plaintext, nil
}

func (s *V2Session) seal(payload []byte, payloadKind string) ([]byte, error) {
	s.txMu.Lock()
	defer s.txMu.Unlock()
	seq, err := s.txCounters.NextTxSeq() // 1..MaxUint64
	if err != nil {
		return nil, err
	}
	wireCounter := seq - 1 // 0-based on wire
	return SealV2Frame(payload, s.sendKey, s.sessionID, s.sendDir, payloadKind, s.cipherName, wireCounter)
}

func (s *V2Session) open(frame []byte, payloadKind string) ([]byte, error) {
	s.rxMu.Lock()
	defer s.rxMu.Unlock()

	expectedSeq := s.rxCounters.RxCounter() // count already accepted -> next expected wire counter
	if err := CheckCounterOverflow(expectedSeq); err != nil {
		return nil, err
	}

	if wireCounter, ok := peekFrameCounter(frame, s.cipherName); ok {
		if wireCounter < expectedSeq {
			if s.latch != nil && s.rxLatchKey != "" {
				// Delegate replay enforcement directly to internal/auth.HostLatch.
				if err := s.latch.AcceptRxCounter(s.rxLatchKey, wireCounter+1); err != nil {
					return nil, err
				}
			}
			return nil, contracts.ErrReplayDetected
		}
		if wireCounter > expectedSeq {
			return nil, ErrE2EEUnexpectedCounter
		}
	}

	plaintext, err := OpenV2Frame(frame, s.recvKey, s.sessionID, s.recvDir, payloadKind, s.cipherName, expectedSeq)
	if err != nil {
		return nil, err
	}
	seq := expectedSeq + 1
	if s.latch != nil && s.rxLatchKey != "" {
		if err := s.latch.AcceptRxCounter(s.rxLatchKey, seq); err != nil {
			return nil, err
		}
	}
	if err := s.rxCounters.AcceptRxSeq(seq); err != nil {
		return nil, err
	}
	return plaintext, nil
}

// NewClientV2Hello builds a fresh client e2ee_hello v2 message and its JSON encoding.
func NewClientV2Hello(clientKP KeyPair, ctx E2EEV2Context, ciphers []string) (E2EEV2Hello, []byte, error) {
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return E2EEV2Hello{}, nil, err
	}
	hello := E2EEV2Hello{
		Type:               "e2ee_hello",
		V:                  2,
		ClientPublicKeyB64: base64.StdEncoding.EncodeToString(clientKP.PublicKey[:]),
		ClientNonceB64:     base64.StdEncoding.EncodeToString(nonce[:]),
		Capabilities: E2EEV2Capabilities{
			Framing:      []int{2},
			PayloadKinds: []string{E2EEV2PayloadText, E2EEV2PayloadBinary},
			Ciphers:      slices.Clone(ciphers),
		},
		Context: ctx,
	}
	raw, err := json.Marshal(hello)
	if err != nil {
		return E2EEV2Hello{}, nil, err
	}
	return hello, raw, nil
}

// CompleteClientV2Handshake completes the initiator side of an E2EE v2 handshake.
func CompleteClientV2Handshake(clientSecret [32]byte, hello E2EEV2Hello, ready E2EEV2Ready, expectedCtx E2EEV2Context) (*V2Session, error) {
	if hello.Context != expectedCtx || ready.Context != expectedCtx {
		return nil, fmt.Errorf("%w: unexpected context", ErrE2EEInvalidHandshake)
	}
	hs, err := ValidateV2Handshake(hello, ready)
	if err != nil {
		return nil, err
	}
	shared, err := DeriveSharedKey(clientSecret, hs.DesktopPublicKey)
	if err != nil {
		return nil, err
	}
	transcript := EncodeV2Transcript(hs)
	sched, err := DeriveV2KeySchedule(shared, transcript, hs.ClientNonce[:], hs.DesktopNonce[:])
	clear(shared[:])
	if err != nil {
		return nil, err
	}
	selectedCipher := ready.Selection.Cipher
	if selectedCipher == "" {
		selectedCipher = E2EEV2CipherXSalsa20Poly1305
	}
	return &V2Session{
		sendKey:    sched.MobileToDesktopKey,
		recvKey:    sched.DesktopToMobileKey,
		sessionID:  sched.SessionID,
		sendDir:    E2EEV2DirectionMobileToDesktop,
		recvDir:    E2EEV2DirectionDesktopToMobile,
		cipherName: selectedCipher,
		transcript: sched.TranscriptHash,
		txCounters: auth.NewCipherSession(),
		rxCounters: auth.NewCipherSession(),
	}, nil
}

// AcceptV2Hello handles a responder-side e2ee_hello frame, strictly delegating
// v1 downgrade refusal (close 4001), pairing revocation, and relay host pinning
// to internal/auth. Returns (session, ready, closeCode, err).
func AcceptV2Hello(
	peerID string,
	rawHello []byte,
	expectedCtx E2EEV2Context,
	serverSecret [32]byte,
	latch contracts.E2EEHostLatch,
	authMgr contracts.AuthManager,
) (*V2Session, *E2EEV2Ready, int, error) {
	if authMgr != nil && peerID != "" && authMgr.IsPairingRevoked(peerID) {
		return nil, nil, E2EEV2DowngradeCloseCode, contracts.ErrPairingRevoked
	}

	var probe map[string]json.RawMessage
	if err := json.Unmarshal(rawHello, &probe); err != nil {
		return nil, nil, E2EEV2DowngradeCloseCode, ErrE2EEInvalidHandshake
	}
	var msgType string
	if rawType, ok := probe["type"]; ok {
		_ = json.Unmarshal(rawType, &msgType)
	}
	if msgType != "e2ee_hello" {
		return nil, nil, E2EEV2DowngradeCloseCode, ErrE2EEInvalidHandshake
	}
	var version int
	if rawV, ok := probe["v"]; ok {
		if err := json.Unmarshal(rawV, &version); err != nil {
			return nil, nil, E2EEV2DowngradeCloseCode, ErrE2EEInvalidHandshake
		}
	}
	if version != 2 {
		// Delegate v1 downgrade check to internal/auth.HostLatch.
		// Fail closed if no latch is configured or if peer/default is already latched to v2.
		if latch == nil {
			return nil, nil, E2EEV2DowngradeCloseCode, auth.ErrDowngradeRejected4001
		}
		if err := latch.AllowV1Handshake(peerID); err != nil {
			return nil, nil, E2EEV2DowngradeCloseCode, err
		}
		if peerID != "default" {
			if err := latch.AllowV1Handshake("default"); err != nil {
				return nil, nil, E2EEV2DowngradeCloseCode, err
			}
		}
		if version != 0 && version != 1 {
			return nil, nil, E2EEV2DowngradeCloseCode, ErrE2EEInvalidHandshake
		}
		rawPub, ok := probe["publicKeyB64"]
		if !ok {
			return nil, nil, E2EEV2DowngradeCloseCode, ErrE2EEInvalidHandshake
		}
		var pubB64 string
		if err := json.Unmarshal(rawPub, &pubB64); err != nil {
			return nil, nil, E2EEV2DowngradeCloseCode, ErrE2EEInvalidHandshake
		}
		clientPub, err := decodeCanonicalBase64Fixed32(pubB64)
		if err != nil {
			return nil, nil, E2EEV2DowngradeCloseCode, ErrE2EEInvalidHandshake
		}
		shared, err := DeriveSharedKey(serverSecret, clientPub)
		if err != nil {
			return nil, nil, E2EEV2DowngradeCloseCode, err
		}
		return &V2Session{
			sendKey:    shared,
			recvKey:    shared,
			legacy:     true,
			txCounters: auth.NewCipherSession(),
			rxCounters: auth.NewCipherSession(),
			latch:      latch,
		}, &E2EEV2Ready{Type: "e2ee_ready"}, 0, nil
	}

	hello, err := decodeStrictHello(rawHello)
	if err != nil {
		return nil, nil, E2EEV2DowngradeCloseCode, err
	}
	if expectedCtx.Transport == E2EEV2TransportRelay {
		if hello.Context.Transport != E2EEV2TransportRelay {
			return nil, nil, E2EEV2DowngradeCloseCode, ErrE2EEInvalidHandshake
		}
		if authMgr != nil {
			if err := authMgr.VerifyRelayHostID(expectedCtx.RelayHostID, hello.Context.RelayHostID); err != nil {
				return nil, nil, E2EEV2DowngradeCloseCode, err
			}
		} else if hello.Context.RelayHostID != expectedCtx.RelayHostID {
			return nil, nil, E2EEV2DowngradeCloseCode, contracts.ErrRelayHostMismatch
		}
	} else if hello.Context != expectedCtx {
		return nil, nil, E2EEV2DowngradeCloseCode, ErrE2EEInvalidHandshake
	}

	serverPub, err := PublicKeyFromSecret(serverSecret)
	if err != nil {
		return nil, nil, E2EEV2DowngradeCloseCode, err
	}
	var desktopNonce [32]byte
	if _, err := rand.Read(desktopNonce[:]); err != nil {
		return nil, nil, E2EEV2DowngradeCloseCode, err
	}
	selectedCipher := ""
	if hello.Capabilities.Ciphers != nil {
		if slices.Contains(hello.Capabilities.Ciphers, E2EEV2CipherAES256GCM) {
			selectedCipher = E2EEV2CipherAES256GCM
		} else {
			selectedCipher = E2EEV2CipherXSalsa20Poly1305
		}
	}
	ready := E2EEV2Ready{
		Type:                "e2ee_ready",
		V:                   2,
		DesktopPublicKeyB64: base64.StdEncoding.EncodeToString(serverPub[:]),
		ClientNonceB64:      hello.ClientNonceB64,
		DesktopNonceB64:     base64.StdEncoding.EncodeToString(desktopNonce[:]),
		Selection: E2EEV2Selection{
			Framing:      2,
			PayloadKinds: []string{E2EEV2PayloadText, E2EEV2PayloadBinary},
			Cipher:       selectedCipher,
		},
		Context: hello.Context,
	}
	hs, err := ValidateV2Handshake(hello, ready)
	if err != nil {
		return nil, nil, E2EEV2DowngradeCloseCode, err
	}
	shared, err := DeriveSharedKey(serverSecret, hs.ClientPublicKey)
	if err != nil {
		return nil, nil, E2EEV2DowngradeCloseCode, err
	}
	transcript := EncodeV2Transcript(hs)
	sched, err := DeriveV2KeySchedule(shared, transcript, hs.ClientNonce[:], hs.DesktopNonce[:])
	clear(shared[:])
	if err != nil {
		return nil, nil, E2EEV2DowngradeCloseCode, err
	}
	effectiveCipher := selectedCipher
	if effectiveCipher == "" {
		effectiveCipher = E2EEV2CipherXSalsa20Poly1305
	}
	rxKey := scopedRxLatchKey(peerID, sched.SessionID)
	return &V2Session{
		sendKey:    sched.DesktopToMobileKey,
		recvKey:    sched.MobileToDesktopKey,
		sessionID:  sched.SessionID,
		sendDir:    E2EEV2DirectionDesktopToMobile,
		recvDir:    E2EEV2DirectionMobileToDesktop,
		cipherName: effectiveCipher,
		transcript: sched.TranscriptHash,
		txCounters: auth.NewCipherSession(),
		rxCounters: auth.NewCipherSession(),
		latch:      latch,
		rxLatchKey: rxKey,
	}, &ready, 0, nil
}

// scopedRxLatchKey derives a per-session peer key within auth.HostLatch's 128-byte
// cap so fresh reconnected sessions start cleanly at wire counter 0 while still
// delegating every inbound frame sequence check to HostLatch.AcceptRxCounter.
func scopedRxLatchKey(peerID string, sessionID [32]byte) string {
	suffix := "#" + hex.EncodeToString(sessionID[:12]) // 25 bytes
	if peerID == "" {
		peerID = "anon"
	}
	maxPrefix := maxLatchKeyLen - len(suffix)
	if len(peerID) > maxPrefix {
		sum := sha256.Sum256([]byte(peerID))
		peerID = hex.EncodeToString(sum[:16])
	}
	return peerID + suffix
}

func decodeStrictHello(raw []byte) (E2EEV2Hello, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var hello E2EEV2Hello
	if err := dec.Decode(&hello); err != nil {
		return E2EEV2Hello{}, fmt.Errorf("%w: %v", ErrE2EEInvalidHandshake, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return E2EEV2Hello{}, fmt.Errorf("%w: trailing data", ErrE2EEInvalidHandshake)
	}
	var rawObj struct {
		Context map[string]json.RawMessage `json:"context"`
	}
	if err := json.Unmarshal(raw, &rawObj); err == nil {
		_, hasRelayID := rawObj.Context["relayHostId"]
		if hello.Context.Transport == E2EEV2TransportDirect && hasRelayID {
			return E2EEV2Hello{}, fmt.Errorf("%w: direct context must not include relayHostId", ErrE2EEInvalidHandshake)
		}
		if hello.Context.Transport == E2EEV2TransportRelay && !hasRelayID {
			return E2EEV2Hello{}, fmt.Errorf("%w: relay context requires relayHostId", ErrE2EEInvalidHandshake)
		}
	}
	return hello, nil
}

func validateContext(ctx E2EEV2Context) bool {
	if ctx.Protocol != MobileE2EEV2Protocol || ctx.Initiator != "mobile" || ctx.Responder != "desktop" {
		return false
	}
	switch ctx.Transport {
	case E2EEV2TransportDirect:
		return ctx.RelayHostID == ""
	case E2EEV2TransportRelay:
		return base64URL16Pattern.MatchString(ctx.RelayHostID)
	default:
		return false
	}
}

func validateCapabilities(c E2EEV2Capabilities) error {
	if len(c.Framing) != 1 || c.Framing[0] != 2 {
		return fmt.Errorf("%w: framing must be [2]", ErrE2EEInvalidHandshake)
	}
	if !isTextBinaryKinds(c.PayloadKinds) {
		return fmt.Errorf("%w: payloadKinds must be [text, binary]", ErrE2EEInvalidHandshake)
	}
	if c.Ciphers != nil {
		if len(c.Ciphers) == 0 || len(c.Ciphers) > 2 {
			return fmt.Errorf("%w: invalid ciphers offer", ErrE2EEInvalidHandshake)
		}
		seen := make(map[string]bool, len(c.Ciphers))
		for _, name := range c.Ciphers {
			if (name != E2EEV2CipherXSalsa20Poly1305 && name != E2EEV2CipherAES256GCM) || seen[name] {
				return fmt.Errorf("%w: invalid or duplicate cipher %q", ErrE2EEInvalidHandshake, name)
			}
			seen[name] = true
		}
	}
	return nil
}

func validateSelection(caps E2EEV2Capabilities, sel E2EEV2Selection) error {
	if sel.Framing != 2 || !isTextBinaryKinds(sel.PayloadKinds) {
		return fmt.Errorf("%w: invalid selection framing/payloadKinds", ErrE2EEInvalidHandshake)
	}
	if caps.Ciphers == nil {
		if sel.Cipher != "" {
			return fmt.Errorf("%w: unexpected cipher selection", ErrE2EEInvalidHandshake)
		}
		return nil
	}
	if !slices.Contains(caps.Ciphers, sel.Cipher) {
		return fmt.Errorf("%w: selected cipher %q not offered", ErrE2EEInvalidHandshake, sel.Cipher)
	}
	return nil
}

func isTextBinaryKinds(kinds []string) bool {
	return len(kinds) == 2 && kinds[0] == E2EEV2PayloadText && kinds[1] == E2EEV2PayloadBinary
}

func decodeCanonicalBase64Fixed32(val string) ([32]byte, error) {
	if len(val) != 44 {
		return [32]byte{}, errors.New("invalid base64 length")
	}
	b, err := decodeCanonicalBase64Bounded(val, 44)
	if err != nil || len(b) != 32 {
		return [32]byte{}, errors.New("invalid canonical base64")
	}
	var out [32]byte
	copy(out[:], b)
	return out, nil
}

func decodeCanonicalBase64Bounded(val string, maxChars int) ([]byte, error) {
	if len(val) > maxChars || len(val)%4 != 0 {
		return nil, errors.New("invalid base64 length")
	}
	decoded, err := base64.StdEncoding.Strict().DecodeString(val)
	if err != nil {
		return nil, err
	}
	if base64.StdEncoding.EncodeToString(decoded) != val {
		return nil, errors.New("non-canonical base64")
	}
	return decoded, nil
}

func directionByte(direction string) (byte, error) {
	switch direction {
	case E2EEV2DirectionMobileToDesktop:
		return 0, nil
	case E2EEV2DirectionDesktopToMobile:
		return 1, nil
	default:
		return 0, fmt.Errorf("%w: invalid direction %q", contracts.ErrInvalidParams, direction)
	}
}

func payloadKindByte(kind string) (byte, error) {
	switch kind {
	case E2EEV2PayloadText:
		return 0, nil
	case E2EEV2PayloadBinary:
		return 1, nil
	default:
		return 0, fmt.Errorf("%w: invalid payloadKind %q", contracts.ErrInvalidParams, kind)
	}
}

func encodeV2Header(sessionID [32]byte, dirByte, kindByte byte, counter uint64) [e2eeHeaderLength]byte {
	var h [e2eeHeaderLength]byte
	copy(h[:e2eeSessionIDLength], sessionID[:])
	h[e2eeSessionIDLength] = dirByte
	h[e2eeSessionIDLength+1] = kindByte
	binary.BigEndian.PutUint64(h[e2eeSessionIDLength+2:], counter)
	return h
}

func encodeV2Nonce(sessionID [32]byte, dirByte, kindByte byte, counter uint64) [e2eeNonceLength]byte {
	var n [e2eeNonceLength]byte
	copy(n[:12], sessionID[:12])
	n[12] = e2eeFrameVersion
	n[13] = dirByte
	n[14] = kindByte
	n[15] = 0
	binary.BigEndian.PutUint64(n[16:24], counter)
	return n
}

func encodeV2AESGCMIV(sessionID [32]byte, dirByte, kindByte byte, counter uint64) [e2eeAESGCMIVLength]byte {
	var iv [e2eeAESGCMIVLength]byte
	iv[0] = sessionID[0]
	iv[1] = sessionID[1]
	iv[2] = e2eeFrameVersion
	iv[3] = (dirByte << 1) | kindByte
	binary.BigEndian.PutUint64(iv[4:12], counter)
	return iv
}

func peekFrameCounter(frame []byte, cipherName string) (uint64, bool) {
	switch cipherName {
	case "", E2EEV2CipherXSalsa20Poly1305:
		if len(frame) < e2eeNonceLength {
			return 0, false
		}
		return binary.BigEndian.Uint64(frame[16:24]), true
	case E2EEV2CipherAES256GCM:
		if len(frame) < e2eeAESGCMIVLength {
			return 0, false
		}
		return binary.BigEndian.Uint64(frame[4:12]), true
	default:
		return 0, false
	}
}
