package transport

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// HostConnStatus mirrors upstream SshConnectionStatus.
type HostConnStatus string

const (
	HostStatusDisconnected    HostConnStatus = "disconnected"
	HostStatusConnecting      HostConnStatus = "connecting"
	HostStatusConnected       HostConnStatus = "connected"
	HostStatusReconnectFailed HostConnStatus = "reconnection-failed"
	HostStatusClosed          HostConnStatus = "closed"
)

// MultiplexerWriterLane matches upstream ssh-multiplexer-transport-writer.ts.
type MultiplexerWriterLane uint8

const (
	LaneOrdinary MultiplexerWriterLane = iota
	LaneControl
	LaneLiveness
)

// ControlWritesBeforeOrdinary matches upstream CONTROL_WRITES_BEFORE_ORDINARY = 4.
const ControlWritesBeforeOrdinary = 4

// ErrHostKeyUnknown indicates the server key is missing from known_hosts and no
// explicit acceptance callback approved it (fail-closed).
var ErrHostKeyUnknown = fmt.Errorf("%w: ssh host key unknown", contracts.ErrUnauthorized)

// ErrHostKeyMismatch indicates the server presented a different host key than
// recorded in known_hosts (fail-closed, never auto-accepted).
var ErrHostKeyMismatch = fmt.Errorf("%w: ssh host key mismatch", contracts.ErrUnauthorized)

// ErrLegacyRelayDropped explicitly marks legacy-relay unsupported per SLIM_ARCHITECTURE.
var ErrLegacyRelayDropped = errors.New("ssh legacy-relay transport is removed")

// SSHConfigHost captures resolved OpenSSH host settings.
type SSHConfigHost struct {
	Alias                 string
	HostName              string
	User                  string
	Port                  int
	IdentityFiles         []string
	IdentitiesOnly        bool
	IdentityAgent         string
	ProxyCommand          string
	ProxyJump             string
	StrictHostKeyChecking string
	UserKnownHostsFile    string
	ServerAliveInterval   time.Duration
	ServerAliveCountMax   int
}

// ParseSSHConfig parses OpenSSH client config text into ordered host blocks.
func ParseSSHConfig(r io.Reader) ([]SSHConfigHost, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	type block struct {
		patterns []string
		cfg      SSHConfigHost
	}
	var blocks []block
	var cur *block

	for _, rawLine := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, val := splitSSHConfigDirective(line)
		if key == "" {
			continue
		}
		keyLower := strings.ToLower(key)
		if keyLower == "host" {
			patterns := strings.Fields(val)
			if len(patterns) == 0 {
				continue
			}
			blocks = append(blocks, block{patterns: patterns})
			cur = &blocks[len(blocks)-1]
			cur.cfg.Alias = patterns[0]
			continue
		}
		if cur == nil {
			// Implicit global wildcard block before first Host directive.
			blocks = append(blocks, block{patterns: []string{"*"}})
			cur = &blocks[len(blocks)-1]
			cur.cfg.Alias = "*"
		}
		switch keyLower {
		case "hostname":
			cur.cfg.HostName = val
		case "user":
			cur.cfg.User = val
		case "port":
			if p, err := strconv.Atoi(val); err == nil && p > 0 && p <= 65535 {
				cur.cfg.Port = p
			}
		case "identityfile":
			cur.cfg.IdentityFiles = append(cur.cfg.IdentityFiles, expandHome(val))
		case "identitiesonly":
			cur.cfg.IdentitiesOnly = strings.EqualFold(val, "yes") || strings.EqualFold(val, "true")
		case "identityagent":
			cur.cfg.IdentityAgent = expandHome(val)
		case "proxycommand":
			cur.cfg.ProxyCommand = val
		case "proxyjump":
			cur.cfg.ProxyJump = val
		case "stricthostkeychecking":
			cur.cfg.StrictHostKeyChecking = strings.ToLower(val)
		case "userknownhostsfile":
			cur.cfg.UserKnownHostsFile = expandHome(val)
		case "serveraliveinterval":
			if secs, err := strconv.Atoi(val); err == nil && secs >= 0 {
				cur.cfg.ServerAliveInterval = time.Duration(secs) * time.Second
			}
		case "serveralivecountmax":
			if cnt, err := strconv.Atoi(val); err == nil && cnt >= 0 {
				cur.cfg.ServerAliveCountMax = cnt
			}
		}
	}

	out := make([]SSHConfigHost, 0, len(blocks))
	for _, b := range blocks {
		c := b.cfg
		c.Alias = strings.Join(b.patterns, " ")
		out = append(out, c)
	}
	return out, nil
}

// ResolveSSHConfig merges all matching Host patterns for alias (first value wins per OpenSSH).
func ResolveSSHConfig(blocks []SSHConfigHost, alias string) SSHConfigHost {
	res := SSHConfigHost{
		Alias:                 alias,
		HostName:              alias,
		Port:                  22,
		StrictHostKeyChecking: "yes",
		ServerAliveCountMax:   3,
	}
	seenHostName, seenUser, seenPort, seenAgent, seenProxy, seenJump, seenStrict, seenKnown, seenKeep, seenCount, seenOnly := false, false, false, false, false, false, false, false, false, false, false
	for _, b := range blocks {
		if !sshHostMatches(strings.Fields(b.Alias), alias) {
			continue
		}
		if b.HostName != "" && !seenHostName {
			res.HostName = b.HostName
			seenHostName = true
		}
		if b.User != "" && !seenUser {
			res.User = b.User
			seenUser = true
		}
		if b.Port != 0 && !seenPort {
			res.Port = b.Port
			seenPort = true
		}
		res.IdentityFiles = append(res.IdentityFiles, b.IdentityFiles...)
		if b.IdentitiesOnly && !seenOnly {
			res.IdentitiesOnly = true
			seenOnly = true
		}
		if b.IdentityAgent != "" && !seenAgent {
			res.IdentityAgent = b.IdentityAgent
			seenAgent = true
		}
		if b.ProxyCommand != "" && !seenProxy {
			res.ProxyCommand = b.ProxyCommand
			seenProxy = true
		}
		if b.ProxyJump != "" && !seenJump {
			res.ProxyJump = b.ProxyJump
			seenJump = true
		}
		if b.StrictHostKeyChecking != "" && !seenStrict {
			res.StrictHostKeyChecking = b.StrictHostKeyChecking
			seenStrict = true
		}
		if b.UserKnownHostsFile != "" && !seenKnown {
			res.UserKnownHostsFile = b.UserKnownHostsFile
			seenKnown = true
		}
		if b.ServerAliveInterval > 0 && !seenKeep {
			res.ServerAliveInterval = b.ServerAliveInterval
			seenKeep = true
		}
		if b.ServerAliveCountMax > 0 && !seenCount {
			res.ServerAliveCountMax = b.ServerAliveCountMax
			seenCount = true
		}
	}
	return res
}

func sshHostMatches(patterns []string, alias string) bool {
	matched := false
	for _, p := range patterns {
		neg := strings.HasPrefix(p, "!")
		if neg {
			p = p[1:]
		}
		ok, err := filepath.Match(strings.ToLower(p), strings.ToLower(alias))
		if err != nil || !ok {
			continue
		}
		if neg {
			return false
		}
		matched = true
	}
	return matched
}

func splitSSHConfigDirective(line string) (string, string) {
	idx := strings.IndexAny(line, " \t=")
	if idx <= 0 {
		return "", ""
	}
	key := strings.TrimSpace(line[:idx])
	val := strings.TrimSpace(strings.TrimLeft(line[idx:], " \t="))
	if len(val) >= 2 && val[0] == '"' && val[len(val)-1] == '"' {
		val = val[1 : len(val)-1]
	}
	return key, val
}

func expandHome(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, strings.TrimPrefix(p, "~"))
		}
	}
	return p
}

// HostKeyAcceptFunc lets a caller explicitly approve an *unknown* (never mismatched) host key.
type HostKeyAcceptFunc func(hostname string, remote net.Addr, key ssh.PublicKey) bool

// KnownHostsEntry holds one parsed OpenSSH known_hosts line.
type KnownHostsEntry struct {
	Patterns []string
	Key      ssh.PublicKey
	Revoked  bool
}

// FormatKnownHostsLine renders a canonical OpenSSH known_hosts line.
func FormatKnownHostsLine(hosts []string, key ssh.PublicKey) string {
	return fmt.Sprintf("%s %s %s",
		strings.Join(hosts, ","),
		key.Type(),
		base64.StdEncoding.EncodeToString(key.Marshal()),
	)
}

// ParseKnownHosts parses OpenSSH known_hosts content (plain, [host]:port,
// hashed |1|<salt>|<hmac-sha1>, and @revoked markers).
func ParseKnownHosts(data []byte) ([]KnownHostsEntry, error) {
	var entries []KnownHostsEntry
	for _, rawLine := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		revoked := false
		if strings.HasPrefix(line, "@revoked ") {
			revoked = true
			line = strings.TrimSpace(strings.TrimPrefix(line, "@revoked "))
		} else if strings.HasPrefix(line, "@cert-authority ") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		key, _, _, _, err := ssh.ParseAuthorizedKey([]byte(strings.Join(fields[1:], " ")))
		if err != nil {
			continue
		}
		entries = append(entries, KnownHostsEntry{
			Patterns: strings.Split(fields[0], ","),
			Key:      key,
			Revoked:  revoked,
		})
	}
	return entries, nil
}

func knownHostMatches(pattern, candidate string) bool {
	if strings.HasPrefix(pattern, "|1|") {
		parts := strings.Split(pattern, "|")
		if len(parts) != 4 {
			return false
		}
		salt, err1 := base64.StdEncoding.DecodeString(parts[2])
		wantHash, err2 := base64.StdEncoding.DecodeString(parts[3])
		if err1 != nil || err2 != nil {
			return false
		}
		mac := hmac.New(sha1.New, salt)
		mac.Write([]byte(candidate))
		return hmac.Equal(mac.Sum(nil), wantHash)
	}
	pat := strings.ToLower(pattern)
	cand := strings.ToLower(candidate)
	if pat == cand {
		return true
	}
	return matchSSHWildcard(pat, cand)
}

// matchSSHWildcard matches OpenSSH '*' and '?' wildcards without treating '[' ']'
// (used in [host]:port known_hosts entries) as character classes.
func matchSSHWildcard(pattern, s string) bool {
	pi, si := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(pattern) && (pattern[pi] == '?' || pattern[pi] == s[si]) {
			pi++
			si++
		} else if pi < len(pattern) && pattern[pi] == '*' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}

func normalizeKnownHostCandidates(hostname string, remote net.Addr) []string {
	cands := []string{}
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		for _, ex := range cands {
			if ex == s {
				return
			}
		}
		cands = append(cands, s)
	}
	add(hostname)
	if h, p, err := net.SplitHostPort(hostname); err == nil {
		if p == "22" {
			add(h)
		}
		add("[" + h + "]:" + p)
	}
	if remote != nil {
		rstr := remote.String()
		add(rstr)
		if h, p, err := net.SplitHostPort(rstr); err == nil {
			if p == "22" {
				add(h)
			}
			add("[" + h + "]:" + p)
		}
	}
	return cands
}

// NewHostKeyCallback builds a fail-closed ssh.HostKeyCallback backed by known_hosts.
// Key mismatches or revoked keys ALWAYS fail with ErrHostKeyMismatch even if acceptUnknown is provided.
// Unknown hosts fail with ErrHostKeyUnknown unless acceptUnknown returns true.
func NewHostKeyCallback(knownHostsFiles []string, acceptUnknown HostKeyAcceptFunc) (ssh.HostKeyCallback, error) {
	var entries []KnownHostsEntry
	for _, f := range knownHostsFiles {
		if f == "" {
			continue
		}
		data, err := os.ReadFile(f)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("read known_hosts %s: %w", f, err)
		}
		parsed, err := ParseKnownHosts(data)
		if err != nil {
			return nil, fmt.Errorf("parse known_hosts %s: %w", f, err)
		}
		entries = append(entries, parsed...)
	}
	return func(hostname string, remote net.Addr, key ssh.PublicKey) error {
		candidates := normalizeKnownHostCandidates(hostname, remote)
		keyBytes := key.Marshal()
		matchedHost := false
		for _, e := range entries {
			hostHit := false
			for _, pat := range e.Patterns {
				for _, cand := range candidates {
					if knownHostMatches(pat, cand) {
						hostHit = true
						break
					}
				}
				if hostHit {
					break
				}
			}
			if !hostHit {
				continue
			}
			if e.Revoked && bytes.Equal(e.Key.Marshal(), keyBytes) {
				return fmt.Errorf("%w: %s (revoked key)", ErrHostKeyMismatch, hostname)
			}
			if !e.Revoked {
				matchedHost = true
				if bytes.Equal(e.Key.Marshal(), keyBytes) {
					return nil
				}
			}
		}
		if matchedHost {
			return fmt.Errorf("%w: %s", ErrHostKeyMismatch, hostname)
		}
		if acceptUnknown != nil && acceptUnknown(hostname, remote, key) {
			return nil
		}
		return fmt.Errorf("%w: %s", ErrHostKeyUnknown, hostname)
	}, nil
}

// SSHAuthConfig supplies authentication methods for native Go SSH connections.
type SSHAuthConfig struct {
	PrivateKeysPEM       [][]byte
	PrivateKeyPassphrase []byte
	IdentityFiles        []string
	AgentSocketPath      string
	AgentSigners         func() ([]ssh.Signer, error)
	KeyboardInteractive  ssh.KeyboardInteractiveChallenge
	ExtraAuthMethods     []ssh.AuthMethod
}

// Minimal SSH agent wire client (PROTOCOL.agent: REQUEST_IDENTITIES=11, SIGN_REQUEST=13).
const (
	sshAgentRequestIdentities byte = 11
	sshAgentIdentitiesAnswer  byte = 12
	sshAgentSignRequest       byte = 13
	sshAgentSignResponse      byte = 14
)

type unixAgentClient struct {
	mu   sync.Mutex
	conn net.Conn
}

func (a *unixAgentClient) signers() ([]ssh.Signer, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writeMsg([]byte{sshAgentRequestIdentities}); err != nil {
		return nil, err
	}
	resp, err := a.readMsg()
	if err != nil {
		return nil, err
	}
	if len(resp) < 5 || resp[0] != sshAgentIdentitiesAnswer {
		return nil, errors.New("ssh-agent: invalid identities response")
	}
	count := int(binary.BigEndian.Uint32(resp[1:5]))
	off := 5
	out := make([]ssh.Signer, 0, count)
	for i := 0; i < count; i++ {
		if off+4 > len(resp) {
			break
		}
		klen := int(binary.BigEndian.Uint32(resp[off : off+4]))
		off += 4
		if off+klen > len(resp) {
			break
		}
		pubBytes := append([]byte(nil), resp[off:off+klen]...)
		off += klen
		if off+4 > len(resp) {
			break
		}
		clen := int(binary.BigEndian.Uint32(resp[off : off+4]))
		off += 4
		if off+clen > len(resp) {
			break
		}
		off += clen
		pub, err := ssh.ParsePublicKey(pubBytes)
		if err != nil {
			continue
		}
		out = append(out, &agentSigner{client: a, pub: pub, blob: pubBytes})
	}
	return out, nil
}

func (a *unixAgentClient) writeMsg(msg []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(msg)))
	if _, err := a.conn.Write(hdr[:]); err != nil {
		return err
	}
	_, err := a.conn.Write(msg)
	return err
}

func (a *unixAgentClient) readMsg() ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(a.conn, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n > 1024*1024 {
		return nil, ErrFrameTooLarge
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(a.conn, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

type agentSigner struct {
	client *unixAgentClient
	pub    ssh.PublicKey
	blob   []byte
}

func (s *agentSigner) PublicKey() ssh.PublicKey { return s.pub }

func (s *agentSigner) Sign(_ io.Reader, data []byte) (*ssh.Signature, error) {
	s.client.mu.Lock()
	defer s.client.mu.Unlock()
	var buf bytes.Buffer
	buf.WriteByte(sshAgentSignRequest)
	writeBytes(&buf, s.blob)
	writeBytes(&buf, data)
	writeU32(&buf, 0)
	if err := s.client.writeMsg(buf.Bytes()); err != nil {
		return nil, err
	}
	resp, err := s.client.readMsg()
	if err != nil {
		return nil, err
	}
	if len(resp) < 5 || resp[0] != sshAgentSignResponse {
		return nil, errors.New("ssh-agent: sign failed")
	}
	slen := int(binary.BigEndian.Uint32(resp[1:5]))
	if len(resp) < 5+slen {
		return nil, errors.New("ssh-agent: truncated signature")
	}
	var sig ssh.Signature
	if err := ssh.Unmarshal(resp[5:5+slen], &sig); err != nil {
		return nil, err
	}
	return &sig, nil
}

// BuildAuthMethods constructs golang.org/x/crypto/ssh auth methods (agent, keys, keyboard-interactive).
func (a SSHAuthConfig) BuildAuthMethods() ([]ssh.AuthMethod, io.Closer, error) {
	var methods []ssh.AuthMethod
	var agentConn io.Closer

	if a.AgentSigners != nil {
		methods = append(methods, ssh.PublicKeysCallback(a.AgentSigners))
	} else if a.AgentSocketPath != "" {
		conn, err := net.Dial("unix", a.AgentSocketPath)
		if err == nil {
			agentConn = conn
			ag := &unixAgentClient{conn: conn}
			methods = append(methods, ssh.PublicKeysCallback(ag.signers))
		}
	}

	var signers []ssh.Signer
	parseKey := func(pem []byte) (ssh.Signer, error) {
		if len(a.PrivateKeyPassphrase) > 0 {
			return ssh.ParsePrivateKeyWithPassphrase(pem, a.PrivateKeyPassphrase)
		}
		return ssh.ParsePrivateKey(pem)
	}
	for _, pem := range a.PrivateKeysPEM {
		s, err := parseKey(pem)
		if err != nil {
			if agentConn != nil {
				_ = agentConn.Close()
			}
			return nil, nil, fmt.Errorf("parse private key: %w", err)
		}
		signers = append(signers, s)
	}
	for _, f := range a.IdentityFiles {
		pem, err := os.ReadFile(f)
		if err != nil {
			if agentConn != nil {
				_ = agentConn.Close()
			}
			return nil, nil, fmt.Errorf("read identity file %s: %w", f, err)
		}
		s, err := parseKey(pem)
		if err != nil {
			if agentConn != nil {
				_ = agentConn.Close()
			}
			return nil, nil, fmt.Errorf("parse identity file %s: %w", f, err)
		}
		signers = append(signers, s)
	}
	if len(signers) > 0 {
		methods = append(methods, ssh.PublicKeys(signers...))
	}
	if a.KeyboardInteractive != nil {
		methods = append(methods, ssh.KeyboardInteractive(a.KeyboardInteractive))
	}
	methods = append(methods, a.ExtraAuthMethods...)
	return methods, agentConn, nil
}

// SSHDialOptions configures an SSHClient connection.
type SSHDialOptions struct {
	Host                string
	Port                int
	User                string
	Auth                SSHAuthConfig
	HostKeyCallback     ssh.HostKeyCallback
	KnownHostsFiles     []string
	AcceptUnknownKey    HostKeyAcceptFunc
	ConnectTimeout      time.Duration
	KeepAliveInterval   time.Duration
	KeepAliveCountMax   int
	DialContext         func(ctx context.Context, network, addr string) (net.Conn, error)
}

// ExecResult captures stdout, stderr, and exit code from a remote SSH exec command.
type ExecResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// SSHClient wraps a native golang.org/x/crypto/ssh client with keepalive monitoring,
// remote command execution, TCP forwarding hooks, and managed orcad probe helpers.
type SSHClient struct {
	client    *ssh.Client
	agentConn io.Closer
	addr      string
	user      string
	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// DialSSH connects using golang.org/x/crypto/ssh with strict fail-closed host-key verification.
func DialSSH(ctx context.Context, opts SSHDialOptions) (*SSHClient, error) {
	if opts.Host == "" {
		return nil, fmt.Errorf("%w: empty ssh host", contracts.ErrInvalidParams)
	}
	port := opts.Port
	if port <= 0 {
		port = 22
	}
	addr := net.JoinHostPort(opts.Host, strconv.Itoa(port))

	hkcb := opts.HostKeyCallback
	if hkcb == nil {
		var err error
		hkcb, err = NewHostKeyCallback(opts.KnownHostsFiles, opts.AcceptUnknownKey)
		if err != nil {
			return nil, err
		}
	}

	methods, agentConn, err := opts.Auth.BuildAuthMethods()
	if err != nil {
		return nil, err
	}
	timeout := opts.ConnectTimeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	cfg := &ssh.ClientConfig{
		User:            opts.User,
		Auth:            methods,
		HostKeyCallback: hkcb,
		Timeout:         timeout,
	}

	dialFn := opts.DialContext
	if dialFn == nil {
		d := &net.Dialer{Timeout: timeout}
		dialFn = d.DialContext
	}
	rawConn, err := dialFn(ctx, "tcp", addr)
	if err != nil {
		if agentConn != nil {
			_ = agentConn.Close()
		}
		return nil, err
	}
	sshConn, chans, reqs, err := ssh.NewClientConn(rawConn, addr, cfg)
	if err != nil {
		_ = rawConn.Close()
		if agentConn != nil {
			_ = agentConn.Close()
		}
		return nil, err
	}
	c := &SSHClient{
		client:    ssh.NewClient(sshConn, chans, reqs),
		agentConn: agentConn,
		addr:      addr,
		user:      opts.User,
		done:      make(chan struct{}),
	}
	if opts.KeepAliveInterval > 0 {
		maxMiss := opts.KeepAliveCountMax
		if maxMiss <= 0 {
			maxMiss = 3
		}
		c.wg.Add(1)
		go c.keepAliveLoop(opts.KeepAliveInterval, maxMiss)
	}
	return c, nil
}

// RawClient exposes the underlying *ssh.Client for subsystem/channel access.
func (c *SSHClient) RawClient() *ssh.Client {
	return c.client
}

// Addr returns the remote host:port.
func (c *SSHClient) Addr() string { return c.addr }

// Done is closed when the SSHClient is closed.
func (c *SSHClient) Done() <-chan struct{} { return c.done }

// Exec runs cmd over a fresh SSH session, honoring ctx cancellation and optional stdin.
func (c *SSHClient) Exec(ctx context.Context, cmd string, stdin io.Reader) (ExecResult, error) {
	sess, err := c.client.NewSession()
	if err != nil {
		return ExecResult{}, err
	}
	defer sess.Close()

	var stdout, stderr bytes.Buffer
	sess.Stdout = &stdout
	sess.Stderr = &stderr
	if stdin != nil {
		sess.Stdin = stdin
	}

	stop := make(chan struct{})
	defer close(stop)
	if ctx != nil {
		go func() {
			select {
			case <-ctx.Done():
				_ = sess.Signal(ssh.SIGTERM)
				_ = sess.Close()
			case <-stop:
			}
		}()
	}

	runErr := sess.Run(cmd)
	res := ExecResult{
		Stdout: stdout.String(),
		Stderr: stderr.String(),
	}
	if runErr != nil {
		var exitErr *ssh.ExitError
		if errors.As(runErr, &exitErr) {
			res.ExitCode = exitErr.ExitStatus()
			return res, nil
		}
		if ctx != nil && ctx.Err() != nil {
			return res, ctx.Err()
		}
		return res, runErr
	}
	return res, nil
}

// DialTCP opens a direct-tcpip channel to addr through the SSH connection.
func (c *SSHClient) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	return c.client.DialContext(ctx, "tcp", addr)
}

// ListenTCP requests a remote tcpip-forward listener on addr.
func (c *SSHClient) ListenTCP(addr string) (net.Listener, error) {
	return c.client.Listen("tcp", addr)
}

// Close tears down the SSH connection and agent socket cleanly.
func (c *SSHClient) Close() error {
	var err error
	c.closeOnce.Do(func() {
		close(c.done)
		err = c.client.Close()
		if c.agentConn != nil {
			_ = c.agentConn.Close()
		}
		c.wg.Wait()
	})
	return err
}

func (c *SSHClient) keepAliveLoop(interval time.Duration, maxMissed int) {
	defer c.wg.Done()
	t := time.NewTicker(interval)
	defer t.Stop()
	missed := 0
	for {
		select {
		case <-c.done:
			return
		case <-t.C:
			_, _, err := c.client.SendRequest("keepalive@openssh.com", true, nil)
			if err != nil {
				missed++
				if missed >= maxMissed {
					_ = c.Close()
					return
				}
			} else {
				missed = 0
			}
		}
	}
}

// RemotePlatformInfo describes a probed remote host OS/architecture/home.
type RemotePlatformInfo struct {
	OS   string
	Arch string
	Home string
}

// ProbeRemotePlatform runs a minimal POSIX uname/HOME probe over SSH exec.
func (c *SSHClient) ProbeRemotePlatform(ctx context.Context) (RemotePlatformInfo, error) {
	res, err := c.Exec(ctx, "uname -s && uname -m && printf '%s\\n' \"$HOME\"", nil)
	if err != nil {
		return RemotePlatformInfo{}, err
	}
	if res.ExitCode != 0 {
		return RemotePlatformInfo{}, fmt.Errorf("platform probe failed (exit %d): %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	lines := strings.Split(strings.TrimSpace(res.Stdout), "\n")
	if len(lines) < 3 {
		return RemotePlatformInfo{}, fmt.Errorf("unexpected platform probe output: %q", res.Stdout)
	}
	return RemotePlatformInfo{
		OS:   strings.ToLower(strings.TrimSpace(lines[0])),
		Arch: strings.ToLower(strings.TrimSpace(lines[1])),
		Home: strings.TrimSpace(lines[2]),
	}, nil
}

// OrcadProbeResult reports whether a managed remote orcad binary is installed and responsive.
type OrcadProbeResult struct {
	Installed bool
	Version   string
	BuildHash string
	Running   bool
	Metadata  string
}

// ProbeRemoteOrcad checks the remote orcad install path and optional orca-runtime.json metadata.
func (c *SSHClient) ProbeRemoteOrcad(ctx context.Context, binaryPath, metadataPath string) (OrcadProbeResult, error) {
	cmd := fmt.Sprintf(
		"if [ -x %s ]; then echo INSTALLED=1; %s --version 2>/dev/null || true; else echo INSTALLED=0; fi; if [ -r %s ]; then echo META_START; cat %s; fi",
		quotePosixShell(binaryPath),
		quotePosixShell(binaryPath),
		quotePosixShell(metadataPath),
		quotePosixShell(metadataPath),
	)
	res, err := c.Exec(ctx, cmd, nil)
	if err != nil {
		return OrcadProbeResult{}, err
	}
	out := OrcadProbeResult{}
	body, meta, hasMeta := strings.Cut(res.Stdout, "META_START\n")
	if hasMeta {
		out.Metadata = strings.TrimSpace(meta)
		out.Running = out.Metadata != ""
	}
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "INSTALLED=1" {
			out.Installed = true
		} else if out.Installed && line != "" && out.Version == "" {
			out.Version = line
		}
	}
	return out, nil
}

// HostEntry tracks a managed SSH host connection inside HostManager.
type HostEntry struct {
	ID         string
	Status     HostConnStatus
	Generation uint64
	Client     *SSHClient
	LastError  string
}

// HostManager manages active SSHClient connections and status transitions.
type HostManager struct {
	mu      sync.Mutex
	entries map[string]*HostEntry
}

// NewHostManager creates an empty HostManager.
func NewHostManager() *HostManager {
	return &HostManager{entries: make(map[string]*HostEntry)}
}

// Register records a connected SSHClient under hostID, closing any previous client.
func (m *HostManager) Register(hostID string, client *SSHClient) uint64 {
	m.mu.Lock()
	e, ok := m.entries[hostID]
	if !ok {
		e = &HostEntry{ID: hostID}
		m.entries[hostID] = e
	}
	prev := e.Client
	e.Client = client
	e.Status = HostStatusConnected
	e.Generation++
	e.LastError = ""
	gen := e.Generation
	m.mu.Unlock()

	if prev != nil && prev != client {
		_ = prev.Close()
	}
	return gen
}

// SetStatus updates the tracked connection status for hostID.
func (m *HostManager) SetStatus(hostID string, status HostConnStatus, lastErr error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[hostID]
	if !ok {
		e = &HostEntry{ID: hostID}
		m.entries[hostID] = e
	}
	e.Status = status
	if lastErr != nil {
		e.LastError = lastErr.Error()
	} else {
		e.LastError = ""
	}
}

// Status returns the current HostConnStatus for hostID.
func (m *HostManager) Status(hostID string) (HostConnStatus, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[hostID]
	if !ok {
		return HostStatusDisconnected, false
	}
	return e.Status, true
}

// Get returns the active SSHClient for hostID.
func (m *HostManager) Get(hostID string) (*SSHClient, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[hostID]
	if !ok || e.Client == nil {
		return nil, false
	}
	return e.Client, true
}

// CloseAll closes every managed SSHClient and marks all entries closed.
func (m *HostManager) CloseAll() {
	m.mu.Lock()
	clients := make([]*SSHClient, 0, len(m.entries))
	for _, e := range m.entries {
		if e.Client != nil {
			clients = append(clients, e.Client)
			e.Client = nil
		}
		e.Status = HostStatusClosed
	}
	m.mu.Unlock()

	for _, c := range clients {
		_ = c.Close()
	}
}

// LaneScheduler schedules SSH multiplexer writes across liveness, control,
// and ordinary lanes (matching ssh-multiplexer-writer-lane-scheduler.ts).
// Liveness always preempts; control gets at most 4 consecutive writes before
// yielding to a waiting ordinary write.
type LaneScheduler[T any] struct {
	mu                       sync.Mutex
	liveness                 []T
	control                  []T
	ordinary                 []T
	controlWritesSinceOrdi   int
}

// NewLaneScheduler constructs an empty LaneScheduler.
func NewLaneScheduler[T any]() *LaneScheduler[T] {
	return &LaneScheduler[T]{}
}

// Enqueue appends item to lane.
func (s *LaneScheduler[T]) Enqueue(item T, lane MultiplexerWriterLane) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch lane {
	case LaneLiveness:
		s.liveness = append(s.liveness, item)
	case LaneControl:
		s.control = append(s.control, item)
	default:
		s.ordinary = append(s.ordinary, item)
	}
}

// Select pops and returns the next item respecting lane priority and fairness.
func (s *LaneScheduler[T]) Select() (T, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var zero T
	if len(s.liveness) > 0 {
		item := s.liveness[0]
		s.liveness = s.liveness[1:]
		return item, true
	}
	if len(s.control) > 0 && (len(s.ordinary) == 0 || s.controlWritesSinceOrdi < ControlWritesBeforeOrdinary) {
		s.controlWritesSinceOrdi++
		item := s.control[0]
		s.control = s.control[1:]
		return item, true
	}
	if len(s.ordinary) > 0 {
		s.controlWritesSinceOrdi = 0
		item := s.ordinary[0]
		s.ordinary = s.ordinary[1:]
		return item, true
	}
	if len(s.control) > 0 {
		item := s.control[0]
		s.control = s.control[1:]
		return item, true
	}
	return zero, false
}

// Clear empties all lanes and returns the discarded items in priority order.
func (s *LaneScheduler[T]) Clear() []T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.controlWritesSinceOrdi = 0
	out := make([]T, 0, len(s.liveness)+len(s.control)+len(s.ordinary))
	out = append(out, s.liveness...)
	out = append(out, s.control...)
	out = append(out, s.ordinary...)
	s.liveness, s.control, s.ordinary = nil, nil, nil
	return out
}

func quotePosixShell(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}
