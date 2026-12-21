package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Upstream port-forwarding constants (forward-local-port-choice.ts).
const (
	LoopbackProbeTimeout = 150 * time.Millisecond
	NextPortAttempts     = 20
	OSPortAttempts       = 5
)

// ForwardDirection distinguishes local (-L) vs remote (-R) port forwards.
type ForwardDirection string

const (
	ForwardLocal  ForwardDirection = "local"
	ForwardRemote ForwardDirection = "remote"
)

// ForwardSpec defines a TCP port forward configuration.
type ForwardSpec struct {
	Direction          ForwardDirection
	LocalHost          string
	LocalPort          int
	PreferredLocalPort int // 0 requests an OS-assigned port; <0 defaults to RemotePort
	RemoteHost         string
	RemotePort         int
}

// ForwardEntry describes an active or saved TCP port forward.
type ForwardEntry struct {
	ID         string
	Direction  ForwardDirection
	LocalHost  string
	LocalPort  int
	RemoteHost string
	RemotePort int
	Active     bool
}

// TCPDialerListener abstracts an SSH (or loopback test) tunnel backend.
type TCPDialerListener interface {
	DialTCP(ctx context.Context, addr string) (net.Conn, error)
	ListenTCP(addr string) (net.Listener, error)
}

// IsLoopbackPortFree probes both 127.0.0.1 and [::1] with LoopbackProbeTimeout.
func IsLoopbackPortFree(port int) bool {
	return !portAnswers("127.0.0.1", port, LoopbackProbeTimeout) &&
		!portAnswers("[::1]", port, LoopbackProbeTimeout)
}

func portAnswers(host string, port int, timeout time.Duration) bool {
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	if host == "[::1]" {
		addr = fmt.Sprintf("[::1]:%d", port)
	}
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// ProbeTCPForwarding checks whether backend can open a TCP forwarding channel to host:port.
func ProbeTCPForwarding(ctx context.Context, backend TCPDialerListener, host string, port int) error {
	if backend == nil {
		return contracts.ErrUnavailable
	}
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	conn, err := backend.DialTCP(ctx, addr)
	if err != nil {
		return fmt.Errorf("tcp forwarding probe failed for %s: %w", addr, err)
	}
	_ = conn.Close()
	return nil
}

// SavedForwardRegistry tracks persisted forward definitions and reserved local ports
// so automatic port selection never hijacks another saved forward's port.
type SavedForwardRegistry struct {
	mu      sync.Mutex
	entries map[string]ForwardEntry
}

// NewSavedForwardRegistry creates an empty SavedForwardRegistry.
func NewSavedForwardRegistry() *SavedForwardRegistry {
	return &SavedForwardRegistry{entries: make(map[string]ForwardEntry)}
}

// Save stores a forward definition.
func (r *SavedForwardRegistry) Save(entry ForwardEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries[entry.ID] = entry
}

// Delete removes a saved forward definition.
func (r *SavedForwardRegistry) Delete(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.entries, id)
}

// List returns snapshots of all saved forwards.
func (r *SavedForwardRegistry) List() []ForwardEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]ForwardEntry, 0, len(r.entries))
	for _, e := range r.entries {
		out = append(out, e)
	}
	return out
}

// ReservedLocalPorts returns all local ports reserved by saved forwards.
func (r *SavedForwardRegistry) ReservedLocalPorts() map[int]struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[int]struct{}, len(r.entries))
	for _, e := range r.entries {
		if e.LocalPort > 0 {
			out[e.LocalPort] = struct{}{}
		}
	}
	return out
}

type activeForward struct {
	entry    ForwardEntry
	listener net.Listener
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// PortForwardManager manages local (-L) and remote (-R) TCP port forwards with
// loopback collision fallback and clean teardown.
type PortForwardManager struct {
	mu       sync.Mutex
	backend  TCPDialerListener
	registry *SavedForwardRegistry
	forwards map[string]*activeForward
	nextID   atomic.Uint64
}

// NewPortForwardManager constructs a PortForwardManager over backend.
func NewPortForwardManager(backend TCPDialerListener, registry *SavedForwardRegistry) *PortForwardManager {
	if registry == nil {
		registry = NewSavedForwardRegistry()
	}
	return &PortForwardManager{
		backend:  backend,
		registry: registry,
		forwards: make(map[string]*activeForward),
	}
}

// StartLocal starts a local (-L) TCP forward with automatic loopback collision fallback.
func (m *PortForwardManager) StartLocal(ctx context.Context, spec ForwardSpec) (ForwardEntry, error) {
	if m.backend == nil {
		return ForwardEntry{}, contracts.ErrUnavailable
	}
	if spec.RemotePort <= 0 || spec.RemotePort > 65535 {
		return ForwardEntry{}, fmt.Errorf("%w: invalid remote port %d", contracts.ErrInvalidParams, spec.RemotePort)
	}
	localHost := spec.LocalHost
	if localHost == "" {
		localHost = "127.0.0.1"
	}
	remoteHost := spec.RemoteHost
	if remoteHost == "" {
		remoteHost = "127.0.0.1"
	}

	ln, chosenPort, err := m.bindLocalWithFallback(localHost, spec.PreferredLocalPort, spec.RemotePort)
	if err != nil {
		return ForwardEntry{}, err
	}

	id := fmt.Sprintf("fwd-L-%d", m.nextID.Add(1))
	fwdCtx, cancel := context.WithCancel(ctx)
	entry := ForwardEntry{
		ID:         id,
		Direction:  ForwardLocal,
		LocalHost:  localHost,
		LocalPort:  chosenPort,
		RemoteHost: remoteHost,
		RemotePort: spec.RemotePort,
		Active:     true,
	}
	af := &activeForward{entry: entry, listener: ln, cancel: cancel}

	m.mu.Lock()
	m.forwards[id] = af
	m.mu.Unlock()
	m.registry.Save(entry)

	remoteAddr := net.JoinHostPort(remoteHost, strconv.Itoa(spec.RemotePort))
	af.wg.Add(1)
	go m.acceptLoop(fwdCtx, af, func(cCtx context.Context) (net.Conn, error) {
		return m.backend.DialTCP(cCtx, remoteAddr)
	})
	return entry, nil
}

// StartRemote starts a remote (-R) TCP forward listening on the remote host and
// dialing the local target.
func (m *PortForwardManager) StartRemote(ctx context.Context, spec ForwardSpec) (ForwardEntry, error) {
	if m.backend == nil {
		return ForwardEntry{}, contracts.ErrUnavailable
	}
	if spec.LocalPort <= 0 || spec.LocalPort > 65535 {
		return ForwardEntry{}, fmt.Errorf("%w: invalid local port %d", contracts.ErrInvalidParams, spec.LocalPort)
	}
	localHost := spec.LocalHost
	if localHost == "" {
		localHost = "127.0.0.1"
	}
	remoteHost := spec.RemoteHost
	if remoteHost == "" {
		remoteHost = "127.0.0.1"
	}

	remoteListenAddr := net.JoinHostPort(remoteHost, strconv.Itoa(spec.RemotePort))
	ln, err := m.backend.ListenTCP(remoteListenAddr)
	if err != nil {
		return ForwardEntry{}, err
	}
	actualRemotePort := spec.RemotePort
	if ta, ok := ln.Addr().(*net.TCPAddr); ok {
		actualRemotePort = ta.Port
	}

	id := fmt.Sprintf("fwd-R-%d", m.nextID.Add(1))
	fwdCtx, cancel := context.WithCancel(ctx)
	entry := ForwardEntry{
		ID:         id,
		Direction:  ForwardRemote,
		LocalHost:  localHost,
		LocalPort:  spec.LocalPort,
		RemoteHost: remoteHost,
		RemotePort: actualRemotePort,
		Active:     true,
	}
	af := &activeForward{entry: entry, listener: ln, cancel: cancel}

	m.mu.Lock()
	m.forwards[id] = af
	m.mu.Unlock()
	m.registry.Save(entry)

	localAddr := net.JoinHostPort(localHost, strconv.Itoa(spec.LocalPort))
	af.wg.Add(1)
	go m.acceptLoop(fwdCtx, af, func(cCtx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(cCtx, "tcp", localAddr)
	})
	return entry, nil
}

// Stop closes the forward listener, cancels active streams, and waits for clean exit.
func (m *PortForwardManager) Stop(id string) error {
	m.mu.Lock()
	af, ok := m.forwards[id]
	if ok {
		delete(m.forwards, id)
	}
	m.mu.Unlock()
	if !ok {
		return nil
	}
	af.cancel()
	err := af.listener.Close()
	af.wg.Wait()
	m.registry.Delete(id)
	return err
}

// CloseAll stops every active port forward cleanly.
func (m *PortForwardManager) CloseAll() {
	m.mu.Lock()
	all := make([]*activeForward, 0, len(m.forwards))
	for id, af := range m.forwards {
		all = append(all, af)
		delete(m.forwards, id)
	}
	m.mu.Unlock()

	for _, af := range all {
		af.cancel()
		_ = af.listener.Close()
		af.wg.Wait()
	}
}

// Active returns snapshots of all currently active forwards.
func (m *PortForwardManager) Active() []ForwardEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ForwardEntry, 0, len(m.forwards))
	for _, af := range m.forwards {
		out = append(out, af.entry)
	}
	return out
}

func (m *PortForwardManager) bindLocalWithFallback(host string, preferred, remotePort int) (net.Listener, int, error) {
	reserved := m.registry.ReservedLocalPorts()
	if preferred == 0 {
		return m.bindOSPort(host, reserved)
	}
	first := preferred
	if first < 0 {
		first = remotePort
	}
	last := first + NextPortAttempts - 1
	if last > 65535 {
		last = 65535
	}
	for candidate := first; candidate <= last; candidate++ {
		if _, isReserved := reserved[candidate]; isReserved {
			continue
		}
		if m.isHeldLocally(candidate) {
			continue
		}
		if !IsLoopbackPortFree(candidate) {
			continue
		}
		ln, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(candidate)))
		if err == nil {
			return ln, candidate, nil
		}
	}
	return m.bindOSPort(host, reserved)
}

func (m *PortForwardManager) bindOSPort(host string, reserved map[int]struct{}) (net.Listener, int, error) {
	var lastErr error
	for i := 0; i < OSPortAttempts; i++ {
		ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
		if err != nil {
			lastErr = err
			continue
		}
		port := ln.Addr().(*net.TCPAddr).Port
		if _, isReserved := reserved[port]; isReserved {
			_ = ln.Close()
			lastErr = errors.New("os-assigned port reserved by another forward")
			continue
		}
		if portAnswers("[::1]", port, LoopbackProbeTimeout) {
			_ = ln.Close()
			lastErr = errors.New("os-assigned port busy on [::1]")
			continue
		}
		return ln, port, nil
	}
	return nil, 0, fmt.Errorf("failed to bind free local port: %w", lastErr)
}

func (m *PortForwardManager) isHeldLocally(port int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, af := range m.forwards {
		if af.entry.Direction == ForwardLocal && af.entry.LocalPort == port {
			return true
		}
	}
	return false
}

func (m *PortForwardManager) acceptLoop(ctx context.Context, af *activeForward, dialPeer func(context.Context) (net.Conn, error)) {
	defer af.wg.Done()
	for {
		src, err := af.listener.Accept()
		if err != nil {
			return
		}
		af.wg.Add(1)
		go func() {
			defer af.wg.Done()
			defer src.Close()
			dst, err := dialPeer(ctx)
			if err != nil {
				return
			}
			defer dst.Close()

			done := make(chan struct{}, 2)
			go func() {
				_, _ = io.Copy(dst, src)
				done <- struct{}{}
			}()
			go func() {
				_, _ = io.Copy(src, dst)
				done <- struct{}{}
			}()
			select {
			case <-done:
			case <-ctx.Done():
			}
		}()
	}
}
