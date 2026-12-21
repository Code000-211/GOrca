package transport

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// WSLHostGatewayProbeScript matches upstream WSL_HOST_GATEWAY_PROBE_SCRIPT.
const WSLHostGatewayProbeScript = `set -f
case "$(uname -r 2>/dev/null)" in *-Microsoft) exit 0 ;; esac
for b in ip /sbin/ip /usr/sbin/ip /bin/ip /usr/bin/ip; do if out=$("$b" route show default 2>/dev/null) && [ -n "$out" ]; then printf "%s\n" "$out" | while IFS= read -r l; do gw=""; dev=""; set -- $l; while [ "$#" -gt 1 ]; do [ "$1" = via ] && [ -z "$gw" ] && gw="${2%%[%]*}"; [ "$1" = dev ] && [ -z "$dev" ] && dev="$2"; shift; done; [ -n "$gw" ] && printf "route=%s@%s\n" "$gw" "$dev"; done; break; fi; done
[ -r /proc/net/route ] && while IFS=" 	" read -r i d g f _ || [ -n "$i" ]; do [ "$d" = 00000000 ] && [ -n "$g" ] && printf "proc_route=%s:%s@%s\n" "$g" "$f" "$i"; done < /proc/net/route
[ -r /etc/resolv.conf ] && while IFS=" 	" read -r k v _ || [ -n "$k" ]; do [ "$k" = nameserver ] && [ -n "$v" ] && printf "resolv=%s\n" "${v%%[%]*}"; done < /etc/resolv.conf
exit 0`

// WSLHostProxyGateway identifies the resolved Windows host gateway address seen from WSL2.
type WSLHostProxyGateway struct {
	Host            string
	VerifiedByRoute bool
}

// WSLConfigSelectsMirroredNetworking reports whether .wslconfig selects mirrored networking.
// [wsl2] takes precedence over [experimental]; UTF-8 BOM is tolerated.
func WSLConfigSelectsMirroredNetworking(text string) bool {
	return parseWSLNetworkingMode(text) == "mirrored"
}

// WSLConfigSelectsNonNatNetworking reports whether .wslconfig selects a mode other than nat/mirrored.
func WSLConfigSelectsNonNatNetworking(text string) bool {
	mode := parseWSLNetworkingMode(text)
	return mode != "" && mode != "nat" && mode != "mirrored"
}

func parseWSLNetworkingMode(text string) string {
	text = strings.TrimPrefix(text, "\uFEFF")
	modes := make(map[string]string)
	section := ""
	for _, raw := range strings.Split(text, "\n") {
		line := strings.TrimSpace(raw)
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = strings.ToLower(strings.TrimSpace(line[1 : len(line)-1]))
			continue
		}
		if section != "wsl2" && section != "experimental" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(k), "networkingMode") {
			val := strings.Trim(strings.TrimSpace(v), "\"")
			if isASCIIAlpha(val) {
				modes[section] = strings.ToLower(val)
			}
		}
	}
	if m, ok := modes["wsl2"]; ok {
		return m
	}
	return modes["experimental"]
}

func isASCIIAlpha(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
			return false
		}
	}
	return true
}

// IsUsableWSLHostGatewayIP mirrors upstream isUsableWslHostGatewayIp: rejects
// public IPs, WSL 2.2+ dnsTunneling stub (10.255.255.254), and link-local fe80::.
func IsUsableWSLHostGatewayIP(rawIP string) bool {
	s := strings.TrimSpace(rawIP)
	if s == "" || s == "10.255.255.254" {
		return false
	}
	ip := net.ParseIP(s)
	if ip == nil {
		return false
	}
	if ip4 := ip.To4(); ip4 != nil {
		a, b := ip4[0], ip4[1]
		return a == 10 ||
			(a == 172 && b >= 16 && b <= 31) ||
			(a == 192 && b == 168) ||
			(a == 169 && b == 254) ||
			(a == 100 && b >= 64 && b <= 127)
	}
	// IPv6 ULA fc00::/7
	return ip[0] >= 0xfc && ip[0] <= 0xfd
}

// ParseWSLHostGatewayOutput parses stdout from WSLHostGatewayProbeScript.
func ParseWSLHostGatewayOutput(stdout string) *WSLHostProxyGateway {
	type route struct {
		ip  string
		dev string
	}
	var routes []route
	var resolv []string

	for _, raw := range strings.Split(stdout, "\n") {
		line := strings.TrimSpace(raw)
		switch {
		case strings.HasPrefix(line, "route="):
			ip, dev, _ := strings.Cut(strings.TrimSpace(line[len("route="):]), "@")
			routes = append(routes, route{ip: strings.TrimSpace(ip), dev: strings.TrimSpace(dev)})
		case strings.HasPrefix(line, "proc_route="):
			if r, ok := parseProcNetRouteGateway(strings.TrimSpace(line[len("proc_route="):])); ok {
				routes = append(routes, route{ip: r.ip, dev: r.dev})
			}
		case strings.HasPrefix(line, "resolv="):
			resolv = append(resolv, strings.TrimSpace(line[len("resolv="):]))
		}
	}

	var chosen *route
	for i := range routes {
		if routes[i].dev == "eth0" && IsUsableWSLHostGatewayIP(routes[i].ip) {
			chosen = &routes[i]
			break
		}
	}
	if chosen == nil {
		for i := range routes {
			if IsUsableWSLHostGatewayIP(routes[i].ip) {
				chosen = &routes[i]
				break
			}
		}
	}
	if chosen != nil {
		return &WSLHostProxyGateway{
			Host:            chosen.ip,
			VerifiedByRoute: chosen.dev == "eth0",
		}
	}
	for _, r := range resolv {
		if IsUsableWSLHostGatewayIP(r) {
			return &WSLHostProxyGateway{Host: r, VerifiedByRoute: false}
		}
	}
	return nil
}

func parseProcNetRouteGateway(entry string) (struct{ ip, dev string }, bool) {
	routePart, dev, _ := strings.Cut(entry, "@")
	gw, flagsHex, _ := strings.Cut(routePart, ":")
	if len(gw) != 8 || flagsHex == "" {
		return struct{ ip, dev string }{}, false
	}
	flags, err := strconv.ParseUint(flagsHex, 16, 32)
	if err != nil || (flags&3) != 3 {
		return struct{ ip, dev string }{}, false
	}
	raw, err := strconv.ParseUint(gw, 16, 32)
	if err != nil {
		return struct{ ip, dev string }{}, false
	}
	ip := fmt.Sprintf("%d.%d.%d.%d", raw&0xff, (raw>>8)&0xff, (raw>>16)&0xff, (raw>>24)&0xff)
	return struct{ ip, dev string }{ip: ip, dev: dev}, true
}

// proxyEnvKeys lists standard proxy environment variable names rewritten for WSL NAT guests.
var proxyEnvKeys = []string{
	"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
	"http_proxy", "https_proxy", "all_proxy",
}

// RewriteEnvLoopbackProxyURLs rewrites loopback proxy URLs to point at gateway.Host.
// Refuses to send proxy credentials over an unverified (non-eth0 or resolv.conf) gateway.
func RewriteEnvLoopbackProxyURLs(env map[string]string, gateway WSLHostProxyGateway) map[string]string {
	if !IsUsableWSLHostGatewayIP(gateway.Host) {
		return nil
	}
	type entry struct {
		key string
		u   *url.URL
	}
	var loopback []entry
	for _, k := range proxyEnvKeys {
		raw := strings.TrimSpace(env[k])
		if raw == "" {
			continue
		}
		if !strings.Contains(raw, "://") {
			raw = "http://" + raw
		}
		u, err := url.Parse(raw)
		if err != nil || !isLoopbackHostname(u.Hostname()) {
			continue
		}
		if !gateway.VerifiedByRoute && u.User != nil {
			// Fail closed: never expose proxy credentials to unverified gateway.
			return nil
		}
		loopback = append(loopback, entry{key: k, u: u})
	}
	if len(loopback) == 0 {
		return nil
	}
	next := make(map[string]string, len(env))
	for k, v := range env {
		next[k] = v
	}
	host := gateway.Host
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	for _, e := range loopback {
		if port := e.u.Port(); port != "" {
			e.u.Host = host + ":" + port
		} else {
			e.u.Host = host
		}
		next[e.key] = e.u.String()
	}
	return next
}

func isLoopbackHostname(hostname string) bool {
	bare := strings.ToLower(strings.Trim(hostname, "[]"))
	if bare == "localhost" || strings.HasSuffix(bare, ".localhost") || bare == "::1" {
		return true
	}
	if ip := net.ParseIP(bare); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

// WSLDistro describes a discovered WSL distribution.
type WSLDistro struct {
	Name      string
	Version   int
	IsDefault bool
	Running   bool
}

// WSLDiscovery discovers installed WSL distributions.
type WSLDiscovery interface {
	ListDistros(ctx context.Context) ([]WSLDistro, error)
}

// WSLRunner executes a script or command inside a WSL distribution.
type WSLRunner interface {
	Run(ctx context.Context, distro, script string) (stdout, stderr string, exitCode int, err error)
}

// WSLStdioRelay runs a 13-byte framed JSON-RPC 2.0 relay over a stdio stream
// (used for both WSL Hook relays and Browser-Network relays) after validating
// the exact ORCA-RELAY v0.1.0 READY\n sentinel handshake.
type WSLStdioRelay struct {
	name    string
	conn    *FramedConn
	mu      sync.Mutex
	pending map[uint32]chan JSONRPCMessage
	nextReq atomic.Uint32
	onNotif func(JSONRPCMessage)
	onExit  func(error)
	started atomic.Bool
}

// WSLRelayOptions configures a WSLStdioRelay.
type WSLRelayOptions struct {
	Name              string
	SentinelTimeout   time.Duration
	KeepAliveInterval time.Duration
	IdleTimeout       time.Duration
	EmitSentinel      bool
	ExpectSentinel    bool
	OnNotification    func(JSONRPCMessage)
	OnExit            func(error)
}

// DialWSLStdioRelay performs the ORCA-RELAY v0.1.0 READY\n handshake on rw and
// promotes it to a 13-byte framed JSON-RPC 2.0 session.
func DialWSLStdioRelay(ctx context.Context, rw io.ReadWriteCloser, opts WSLRelayOptions) (*WSLStdioRelay, error) {
	if opts.EmitSentinel {
		if err := WriteSentinel(rw); err != nil {
			_ = rw.Close()
			return nil, err
		}
	}
	var br *bufio.Reader
	if opts.ExpectSentinel {
		var err error
		br, err = ValidateSentinel(ctx, rw, opts.SentinelTimeout)
		if err != nil {
			_ = rw.Close()
			return nil, err
		}
	}

	r := &WSLStdioRelay{
		name:    opts.Name,
		pending: make(map[uint32]chan JSONRPCMessage),
		onNotif: opts.OnNotification,
		onExit:  opts.OnExit,
	}
	r.conn = NewFramedConn(rw, br, FramedConnOptions{
		KeepAliveInterval: opts.KeepAliveInterval,
		IdleTimeout:       opts.IdleTimeout,
		OnFrame:           r.handleFrame,
		OnClose:           r.handleClose,
	})
	r.started.Store(true)
	r.conn.Start()
	return r, nil
}

// SendHandshake transmits a type-2 Handshake frame with optional JSON payload.
func (r *WSLStdioRelay) SendHandshake(payload []byte) error {
	_, err := r.conn.SendFrame(MessageTypeHandshake, payload)
	return err
}

// Call sends a JSON-RPC 2.0 request and waits for the correlated response or ctx cancellation.
func (r *WSLStdioRelay) Call(ctx context.Context, method string, params any) (JSONRPCMessage, error) {
	var rawParams json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return JSONRPCMessage{}, fmt.Errorf("marshal params: %w", err)
		}
		rawParams = b
	}
	id := r.nextReq.Add(1)
	ch := make(chan JSONRPCMessage, 1)

	r.mu.Lock()
	r.pending[id] = ch
	r.mu.Unlock()

	msg := JSONRPCMessage{
		JSONRPC: "2.0",
		ID:      &id,
		Method:  method,
		Params:  rawParams,
	}
	if _, err := r.conn.SendJSONRPC(msg); err != nil {
		r.mu.Lock()
		delete(r.pending, id)
		r.mu.Unlock()
		return JSONRPCMessage{}, err
	}

	select {
	case <-ctx.Done():
		r.mu.Lock()
		delete(r.pending, id)
		r.mu.Unlock()
		return JSONRPCMessage{}, ctx.Err()
	case <-r.conn.Done():
		return JSONRPCMessage{}, errors.Join(ErrRelayClosed, r.conn.CloseError())
	case resp := <-ch:
		return resp, nil
	}
}

// Notify sends a JSON-RPC 2.0 notification (no ID, no response expected).
func (r *WSLStdioRelay) Notify(method string, params any) error {
	var rawParams json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return fmt.Errorf("marshal params: %w", err)
		}
		rawParams = b
	}
	_, err := r.conn.SendJSONRPC(JSONRPCMessage{
		JSONRPC: "2.0",
		Method:  method,
		Params:  rawParams,
	})
	return err
}

// Done is closed when the underlying framed stream exits.
func (r *WSLStdioRelay) Done() <-chan struct{} {
	return r.conn.Done()
}

// Close closes the relay cleanly and unblocks all pending calls.
func (r *WSLStdioRelay) Close() error {
	return r.conn.Close(ErrRelayClosed)
}

func (r *WSLStdioRelay) handleFrame(f Frame) {
	if f.Type == MessageTypeHandshake {
		if r.onNotif != nil {
			r.onNotif(JSONRPCMessage{JSONRPC: "2.0", Method: "relay.handshake", Params: f.Payload})
		}
		return
	}
	if f.Type != MessageTypeRegular {
		return
	}
	msg, err := ParseJSONRPCMessage(f.Payload)
	if err != nil {
		return
	}
	if msg.ID != nil && msg.Method == "" {
		r.mu.Lock()
		ch, ok := r.pending[*msg.ID]
		if ok {
			delete(r.pending, *msg.ID)
		}
		r.mu.Unlock()
		if ok {
			ch <- msg
		}
		return
	}
	if r.onNotif != nil {
		r.onNotif(msg)
	}
}

func (r *WSLStdioRelay) handleClose(err error) {
	r.mu.Lock()
	pending := r.pending
	r.pending = make(map[uint32]chan JSONRPCMessage)
	r.mu.Unlock()
	for _, ch := range pending {
		close(ch)
	}
	if r.onExit != nil {
		r.onExit(err)
	}
}

// NewWSLHookRelay creates a hook relay labeled "wsl-hook" expecting the ready sentinel.
func NewWSLHookRelay(ctx context.Context, rw io.ReadWriteCloser, onNotif func(JSONRPCMessage), onExit func(error)) (*WSLStdioRelay, error) {
	return DialWSLStdioRelay(ctx, rw, WSLRelayOptions{
		Name:           "wsl-hook",
		ExpectSentinel: true,
		OnNotification: onNotif,
		OnExit:         onExit,
	})
}

// NewWSLBrowserNetworkRelay creates a browser-network relay labeled "wsl-browser-network" expecting the ready sentinel.
func NewWSLBrowserNetworkRelay(ctx context.Context, rw io.ReadWriteCloser, onNotif func(JSONRPCMessage), onExit func(error)) (*WSLStdioRelay, error) {
	return DialWSLStdioRelay(ctx, rw, WSLRelayOptions{
		Name:           "wsl-browser-network",
		ExpectSentinel: true,
		OnNotification: onNotif,
		OnExit:         onExit,
	})
}
