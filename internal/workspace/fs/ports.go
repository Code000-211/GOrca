package fs

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const tcpStateListen = "0A"

// ListeningSocket represents one TCP socket in LISTEN state parsed from /proc/net/tcp*.
type ListeningSocket struct {
	LocalIP  netip.Addr
	Port     uint16
	Inode    uint64
	Protocol string // "tcp" or "tcp6"
}

// WorkspacePort enriches a ListeningSocket with owning process metadata and matched workspace root.
type WorkspacePort struct {
	ListeningSocket
	PID           int
	Command       string
	Cmdline       string
	CWD           string
	WorkspaceRoot string
}

// ParseProcNetTCP parses Linux /proc/net/tcp (ipv6=false) or /proc/net/tcp6 (ipv6=true)
// contents and returns only sockets in TCP_LISTEN (0x0A) state.
func ParseProcNetTCP(data []byte, ipv6 bool) ([]ListeningSocket, error) {
	proto := "tcp"
	if ipv6 {
		proto = "tcp6"
	}
	lines := strings.Split(string(data), "\n")
	var out []ListeningSocket
	for _, raw := range lines {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "sl ") || strings.HasPrefix(line, "sl\t") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}
		// fields[3] is socket state (hex). 0A == TCP_LISTEN.
		if !strings.EqualFold(fields[3], tcpStateListen) {
			continue
		}
		ip, port, ok := parseProcAddrPort(fields[1], ipv6)
		if !ok || port == 0 {
			continue
		}
		inode, err := strconv.ParseUint(fields[9], 10, 64)
		if err != nil {
			continue
		}
		out = append(out, ListeningSocket{
			LocalIP:  ip,
			Port:     port,
			Inode:    inode,
			Protocol: proto,
		})
	}
	return out, nil
}

func parseProcAddrPort(field string, ipv6 bool) (netip.Addr, uint16, bool) {
	ipHex, portHex, ok := strings.Cut(field, ":")
	if !ok {
		return netip.Addr{}, 0, false
	}
	p64, err := strconv.ParseUint(portHex, 16, 16)
	if err != nil {
		return netip.Addr{}, 0, false
	}
	raw, err := hex.DecodeString(ipHex)
	if err != nil {
		return netip.Addr{}, 0, false
	}
	if !ipv6 {
		if len(raw) != 4 {
			return netip.Addr{}, 0, false
		}
		// Linux /proc/net/tcp encodes IPv4 address as little-endian uint32.
		v := binary.LittleEndian.Uint32(raw)
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], v)
		return netip.AddrFrom4(b), uint16(p64), true
	}
	if len(raw) != 16 {
		return netip.Addr{}, 0, false
	}
	// Linux /proc/net/tcp6 encodes four little-endian uint32 words.
	var b [16]byte
	for i := 0; i < 4; i++ {
		w := binary.LittleEndian.Uint32(raw[i*4 : i*4+4])
		binary.BigEndian.PutUint32(b[i*4:i*4+4], w)
	}
	return netip.AddrFrom16(b), uint16(p64), true
}

// ScanListeningPorts discovers listening TCP ports via /proc/net/tcp and /proc/net/tcp6,
// maps socket inodes to owning PIDs when accessible, and associates processes to workspaceRoots.
func ScanListeningPorts(ctx context.Context, workspaceRoots []string) ([]WorkspacePort, error) {
	return scanListeningPortsFromProc(ctx, "/proc", workspaceRoots)
}

func scanListeningPortsFromProc(ctx context.Context, procRoot string, workspaceRoots []string) ([]WorkspacePort, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var sockets []ListeningSocket
	if data, err := os.ReadFile(filepath.Join(procRoot, "net", "tcp")); err == nil {
		v4, _ := ParseProcNetTCP(data, false)
		sockets = append(sockets, v4...)
	}
	if data, err := os.ReadFile(filepath.Join(procRoot, "net", "tcp6")); err == nil {
		v6, _ := ParseProcNetTCP(data, true)
		sockets = append(sockets, v6...)
	}
	if len(sockets) == 0 {
		return nil, nil
	}

	wanted := make(map[uint64]struct{}, len(sockets))
	for _, s := range sockets {
		if s.Inode > 0 {
			wanted[s.Inode] = struct{}{}
		}
	}

	inodeToProc := mapInodesToProcesses(ctx, procRoot, wanted)

	normRoots := normalizeRoots(workspaceRoots)
	ports := make([]WorkspacePort, 0, len(sockets))
	for _, s := range sockets {
		wp := WorkspacePort{ListeningSocket: s}
		if info, ok := inodeToProc[s.Inode]; ok {
			wp.PID = info.pid
			wp.Command = info.comm
			wp.Cmdline = info.cmdline
			wp.CWD = info.cwd
			wp.WorkspaceRoot = matchWorkspaceRoot(info.cwd, normRoots)
		}
		ports = append(ports, wp)
	}

	sort.Slice(ports, func(i, j int) bool {
		if ports[i].Port != ports[j].Port {
			return ports[i].Port < ports[j].Port
		}
		if ports[i].Protocol != ports[j].Protocol {
			return ports[i].Protocol < ports[j].Protocol
		}
		return ports[i].PID < ports[j].PID
	})
	return ports, nil
}

type procSocketOwner struct {
	pid     int
	comm    string
	cmdline string
	cwd     string
}

func mapInodesToProcesses(ctx context.Context, procRoot string, wanted map[uint64]struct{}) map[uint64]procSocketOwner {
	owners := make(map[uint64]procSocketOwner)
	if len(wanted) == 0 {
		return owners
	}
	entries, err := os.ReadDir(procRoot)
	if err != nil {
		return owners
	}
	for _, ent := range entries {
		if ctx.Err() != nil {
			break
		}
		if !ent.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(ent.Name())
		if err != nil || pid <= 0 {
			continue
		}
		pidDir := filepath.Join(procRoot, ent.Name())
		fdDir := filepath.Join(pidDir, "fd")
		fds, err := os.ReadDir(fdDir)
		if err != nil {
			continue
		}
		var info *procSocketOwner
		for _, fd := range fds {
			target, err := os.Readlink(filepath.Join(fdDir, fd.Name()))
			if err != nil {
				continue
			}
			inode, ok := parseSocketInodeLink(target)
			if !ok {
				continue
			}
			if _, need := wanted[inode]; !need {
				continue
			}
			if info == nil {
				info = readProcOwner(pid, pidDir)
			}
			owners[inode] = *info
		}
	}
	return owners
}

func parseSocketInodeLink(target string) (uint64, bool) {
	if !strings.HasPrefix(target, "socket:[") || !strings.HasSuffix(target, "]") {
		return 0, false
	}
	numStr := target[len("socket:[") : len(target)-1]
	inode, err := strconv.ParseUint(numStr, 10, 64)
	if err != nil {
		return 0, false
	}
	return inode, true
}

func readProcOwner(pid int, pidDir string) *procSocketOwner {
	o := &procSocketOwner{pid: pid}
	if b, err := os.ReadFile(filepath.Join(pidDir, "comm")); err == nil {
		o.comm = strings.TrimSpace(string(b))
	}
	if b, err := os.ReadFile(filepath.Join(pidDir, "cmdline")); err == nil && len(b) > 0 {
		parts := bytes.Split(bytes.TrimRight(b, "\x00"), []byte{0})
		strs := make([]string, 0, len(parts))
		for _, p := range parts {
			if len(p) > 0 {
				strs = append(strs, string(p))
			}
		}
		o.cmdline = strings.Join(strs, " ")
	}
	if cwd, err := os.Readlink(filepath.Join(pidDir, "cwd")); err == nil {
		o.cwd = filepath.Clean(cwd)
	}
	return o
}

func normalizeRoots(roots []string) []string {
	out := make([]string, 0, len(roots))
	for _, r := range roots {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		clean := filepath.Clean(r)
		if abs, err := filepath.Abs(clean); err == nil {
			clean = abs
		}
		out = append(out, clean)
	}
	// Sort longest first so nested worktrees match the most specific root.
	sort.Slice(out, func(i, j int) bool { return len(out[i]) > len(out[j]) })
	return out
}

func matchWorkspaceRoot(cwd string, normRoots []string) string {
	if cwd == "" || len(normRoots) == 0 {
		return ""
	}
	cleanCWD := filepath.Clean(cwd)
	for _, root := range normRoots {
		if cleanCWD == root || strings.HasPrefix(cleanCWD, root+string(filepath.Separator)) {
			return root
		}
	}
	return ""
}
