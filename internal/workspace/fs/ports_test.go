package fs

import (
	"context"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestParseProcNetTCP(t *testing.T) {
	v4 := `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:1F90 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 12345 1 0000000000000000 100 0 0 10 0
   1: 0100007F:9ABC 0100007F:1F90 01 00000000:00000000 00:00000000 00000000  1000        0 99999 1 0000000000000000 100 0 0 10 0
   2: 00000000:0050 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 54321 1 0000000000000000 100 0 0 10 0
   bad line skipped
`
	got4, err := ParseProcNetTCP([]byte(v4), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(got4) != 2 {
		t.Fatalf("expected 2 IPv4 LISTEN sockets, got %+v", got4)
	}
	if got4[0].LocalIP != netip.MustParseAddr("127.0.0.1") || got4[0].Port != 8080 || got4[0].Inode != 12345 {
		t.Fatalf("unexpected first v4 socket: %+v", got4[0])
	}
	if got4[1].LocalIP != netip.MustParseAddr("0.0.0.0") || got4[1].Port != 80 || got4[1].Inode != 54321 {
		t.Fatalf("unexpected second v4 socket: %+v", got4[1])
	}

	v6 := `  sl  local_address                         remote_address                        st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 00000000000000000000000001000000:0BB8 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 77777 1 0000000000000000 100 0 0 10 0
   1: 0000000000000000FFFF00000100007F:1F40 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 88888 1 0000000000000000 100 0 0 10 0
`
	got6, err := ParseProcNetTCP([]byte(v6), true)
	if err != nil {
		t.Fatal(err)
	}
	if len(got6) != 2 {
		t.Fatalf("expected 2 IPv6 LISTEN sockets, got %+v", got6)
	}
	if got6[0].LocalIP != netip.MustParseAddr("::1") || got6[0].Port != 3000 || got6[0].Inode != 77777 {
		t.Fatalf("unexpected first v6 socket: %+v", got6[0])
	}
	if got6[1].LocalIP != netip.MustParseAddr("::ffff:127.0.0.1") || got6[1].Port != 8000 || got6[1].Inode != 88888 {
		t.Fatalf("unexpected second v6 socket: %+v", got6[1])
	}
}

func TestScanListeningPortsLiveAndSynthetic(t *testing.T) {
	// Synthetic /proc tree verifies PID/comm/cmdline/CWD longest-prefix matching.
	proc := t.TempDir()
	wsOuter := "/work/repo"
	wsInner := "/work/repo/wt-a"
	_ = os.MkdirAll(filepath.Join(proc, "net"), 0o755)
	_ = os.MkdirAll(filepath.Join(proc, "4242", "fd"), 0o755)
	_ = os.WriteFile(filepath.Join(proc, "net", "tcp"), []byte(
		"  sl  local_address rem_address st tx rx tr tm ret uid to inode\n"+
			"   0: 0100007F:1435 00000000:0000 0A 0:0 0:0 0 1000 0 65432 1 0 100 0 0 10 0\n",
	), 0o644)
	_ = os.WriteFile(filepath.Join(proc, "4242", "comm"), []byte("vite\n"), 0o644)
	_ = os.WriteFile(filepath.Join(proc, "4242", "cmdline"), []byte("node\x00vite\x00--port\x005173\x00"), 0o644)
	_ = os.Symlink("socket:[65432]", filepath.Join(proc, "4242", "fd", "7"))
	_ = os.Symlink(wsInner+"/apps/web", filepath.Join(proc, "4242", "cwd"))

	ports, err := scanListeningPortsFromProc(context.Background(), proc, []string{wsOuter, wsInner})
	if err != nil {
		t.Fatal(err)
	}
	if len(ports) != 1 || ports[0].Port != 5173 || ports[0].PID != 4242 || ports[0].Command != "vite" || ports[0].WorkspaceRoot != wsInner {
		t.Fatalf("unexpected synthetic port scan: %+v", ports)
	}

	// Real live loopback listener test against /proc/net/tcp*.
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	_, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	wantPort, _ := strconv.Atoi(portStr)
	live, err := ScanListeningPorts(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, p := range live {
		if int(p.Port) == wantPort {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("live listener port %d not discovered via /proc/net/tcp*", wantPort)
	}
}
