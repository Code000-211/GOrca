package daemon

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/remote/transport"
	"github.com/Code000-211/GORCA/internal/rpc"
	workfs "github.com/Code000-211/GORCA/internal/workspace/fs"
)

type sshCtxKey struct{}

type sshExecCtx struct {
	daemon   *Daemon
	targetID string
}

type sshSlotReg struct {
	r *rpc.Router
	d *Daemon
}

func (s sshSlotReg) Register(method string, h rpc.MethodHandler) {
	s.r.Register(method, func(ctx context.Context, cc rpc.CallContext, p json.RawMessage) (any, error) {
		return h(s.d.withSSHSlot(ctx), cc, p)
	})
}

type sshExitError struct {
	code int
	msg  string
}

func (e *sshExitError) Error() string {
	if e.msg != "" {
		return fmt.Sprintf("exit status %d: %s", e.code, e.msg)
	}
	return fmt.Sprintf("exit status %d", e.code)
}

func (e *sshExitError) ExitCode() int { return e.code }

func (d *Daemon) withSSHSlot(ctx context.Context) context.Context {
	if d == nil {
		return ctx
	}
	return context.WithValue(ctx, sshCtxKey{}, &sshExecCtx{daemon: d})
}

func (d *Daemon) setSSHTargetOnSlot(ctx context.Context, targetID string) {
	targetID = strings.TrimSpace(targetID)
	if ctx == nil || targetID == "" {
		return
	}
	if slot, ok := ctx.Value(sshCtxKey{}).(*sshExecCtx); ok && slot != nil {
		slot.targetID = targetID
	}
}

func (d *Daemon) withSSHTarget(ctx context.Context, targetID string) context.Context {
	targetID = strings.TrimSpace(targetID)
	if d == nil || targetID == "" {
		return ctx
	}
	return context.WithValue(ctx, sshCtxKey{}, &sshExecCtx{daemon: d, targetID: targetID})
}

func sshExecFromCtx(ctx context.Context) (*Daemon, string, bool) {
	if ctx == nil {
		return nil, "", false
	}
	v, ok := ctx.Value(sshCtxKey{}).(*sshExecCtx)
	if !ok || v == nil || v.daemon == nil || v.targetID == "" {
		return nil, "", false
	}
	return v.daemon, v.targetID, true
}

func sshTargetUsername(rec sshTargetRecord) string {
	return extFirstNonEmpty(strings.TrimSpace(rec.Username), strings.TrimSpace(rec.User))
}

func (d *Daemon) sshProviderEpoch() string {
	d.mu.Lock()
	rid := d.runtimeID
	d.mu.Unlock()
	if rid == "" {
		rid = "local"
	}
	return "ssh-epoch-" + rid
}

func (d *Daemon) sshConnectionStateDTO(targetID string) map[string]any {
	st := d.extState()
	status := transport.HostStatusDisconnected
	if d.hostMgr != nil {
		if s, ok := d.hostMgr.Status(targetID); ok {
			status = s
		}
	}
	// Map internal "closed" status to upstream-admissible "disconnected".
	statusStr := string(status)
	if statusStr == string(transport.HostStatusClosed) || statusStr == "" {
		statusStr = string(transport.HostStatusDisconnected)
	}

	st.mu.Lock()
	gen := st.sshConnGen[targetID]
	lastErr := st.sshLastErr[targetID]
	client := st.sshClients[targetID]
	st.mu.Unlock()

	if status == transport.HostStatusConnected && client != nil {
		select {
		case <-client.Done():
			status = transport.HostStatusDisconnected
			statusStr = string(transport.HostStatusDisconnected)
			if d.hostMgr != nil {
				d.hostMgr.SetStatus(targetID, transport.HostStatusDisconnected, nil)
			}
		default:
		}
	}

	var errVal any = nil
	if lastErr != "" && status != transport.HostStatusConnected {
		errVal = lastErr
	}
	state := map[string]any{
		"targetId":         targetID,
		"status":           statusStr,
		"error":            errVal,
		"reconnectAttempt": 0,
		"providerEpoch":    nil,
	}
	if status == transport.HostStatusConnected {
		if gen == 0 {
			gen = 1
		}
		state["providerEpoch"] = d.sshProviderEpoch()
		state["connectionGeneration"] = gen
		state["remotePlatform"] = "linux"
		state["supportsFolderDownload"] = false
	}
	return state
}

func (d *Daemon) sshTargetDTO(rec sshTargetRecord) map[string]any {
	user := sshTargetUsername(rec)
	st := d.sshConnectionStateDTO(rec.ID)
	statusStr, _ := st["status"].(string)
	connected := statusStr == string(transport.HostStatusConnected)
	gen := rec.Generation
	if gen == 0 {
		gen = 1
	}
	port := rec.Port
	if port <= 0 {
		port = 22
	}
	source := rec.Source
	if source == "" {
		source = "manual"
	}
	out := map[string]any{
		"id":               rec.ID,
		"label":            extFirstNonEmpty(rec.Label, rec.ID, rec.Host),
		"host":             rec.Host,
		"port":             port,
		"username":         user,
		"user":             user,
		"identityFile":     rec.IdentityFile,
		"knownHostsFile":   rec.KnownHostsFile,
		"jumpHost":         rec.JumpHost,
		"source":           source,
		"generation":       gen,
		"tags":             rec.Tags,
		"status":           statusStr,
		"connectionStatus": statusStr,
		"connected":        connected,
		"createdAt":        rec.CreatedAt,
		"updatedAt":        rec.UpdatedAt,
	}
	if rec.ConfigHost != "" {
		out["configHost"] = rec.ConfigHost
	}
	if connected {
		out["remotePlatform"] = "linux"
		out["os"] = "linux"
	}
	return out
}

func (d *Daemon) sshTargetSummaryDTO(rec sshTargetRecord) map[string]any {
	user := sshTargetUsername(rec)
	st := d.sshConnectionStateDTO(rec.ID)
	statusStr, _ := st["status"].(string)
	connected := statusStr == string(transport.HostStatusConnected)
	gen := rec.Generation
	if gen == 0 {
		gen = 1
	}
	port := rec.Port
	if port <= 0 {
		port = 22
	}
	out := map[string]any{
		"id":               rec.ID,
		"label":            extFirstNonEmpty(rec.Label, rec.ID, rec.Host),
		"host":             rec.Host,
		"port":             port,
		"username":         user,
		"user":             user,
		"generation":       gen,
		"status":           statusStr,
		"connectionStatus": statusStr,
		"connected":        connected,
	}
	if connected {
		out["remotePlatform"] = "linux"
		out["os"] = "linux"
	}
	return out
}

// seedSSHTargetsFromConfig imports non-wildcard hosts from ~/.ssh/config into
// ext.ssh.targets without overwriting manually edited or previously removed hosts.
func (d *Daemon) seedSSHTargetsFromConfig(ctx context.Context) {
	if !d.cfg.AutoImportSSHConfig || d.store == nil {
		return
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return
	}
	cfgPath := filepath.Join(home, ".ssh", "config")
	f, err := os.Open(cfgPath)
	if err != nil {
		return
	}
	hosts, err := transport.ParseSSHConfig(f)
	_ = f.Close()
	if err != nil || len(hosts) == 0 {
		return
	}

	st := d.extState()
	removedMap := d.loadSSHRemovedLabelsMap(ctx)
	var autoConnectIDs []string

	_, err = updateExtJSON(ctx, d, st, extKeySSHTargets, map[string]sshTargetRecord{}, func(m *map[string]sshTargetRecord) error {
		if *m == nil {
			*m = make(map[string]sshTargetRecord)
		}
		now := extNowISO()
		for _, h := range hosts {
			alias := strings.TrimSpace(h.Alias)
			if alias == "" || strings.ContainsAny(alias, "*?!") {
				continue
			}
			hostName := strings.TrimSpace(h.HostName)
			if hostName == "" {
				continue
			}
			// Skip hosts that require ProxyJump unless explicitly added or already present,
			// since direct transport.DialSSH connects over direct TCP; keep direct hosts
			// like iks cleanly accessible. Still import them if they don't exist yet?
			// Wait: importing direct hosts (ProxyJump == "") avoids unreachable jump duplicates
			// while keeping iks and other direct hosts immediately usable.
			if strings.TrimSpace(h.ProxyJump) != "" {
				continue
			}
			// Skip git-only forge aliases (e.g. git@github.com, git@git.example.com).
			if strings.EqualFold(strings.TrimSpace(h.User), "git") {
				continue
			}
			if _, wasRemoved := removedMap[alias]; wasRemoved {
				continue
			}
			if existing, exists := (*m)[alias]; exists {
				if existing.JumpHost == "" {
					autoConnectIDs = append(autoConnectIDs, alias)
				}
				continue
			}
			port := h.Port
			if port <= 0 {
				port = 22
			}
			var idFile string
			if len(h.IdentityFiles) > 0 {
				idFile = h.IdentityFiles[0]
			}
			user := strings.TrimSpace(h.User)
			if user == "" {
				user = os.Getenv("USER")
			}
			(*m)[alias] = sshTargetRecord{
				ID:             alias,
				Label:          alias,
				ConfigHost:     alias,
				Host:           hostName,
				Port:           port,
				User:           user,
				Username:       user,
				IdentityFile:   idFile,
				KnownHostsFile: h.UserKnownHostsFile,
				JumpHost:       h.ProxyJump,
				Source:         "ssh-config",
				Generation:     1,
				CreatedAt:      now,
				UpdatedAt:      now,
			}
			autoConnectIDs = append(autoConnectIDs, alias)
		}
		return nil
	})
	if err != nil {
		return
	}

	// Best-effort non-blocking background pre-connect so imported hosts (like iks)
	// appear as connected immediately in Orca Web.
	for _, tid := range autoConnectIDs {
		id := tid
		go func() {
			cctx, cancel := context.WithTimeout(d.LiveContext(), 5*time.Second)
			defer cancel()
			_, _, _, _ = d.sshConnectTarget(cctx, id, "", 0, "", "", "", 5*time.Second)
		}()
	}
}

func (d *Daemon) loadSSHRemovedLabelsMap(ctx context.Context) map[string]string {
	if d.store == nil {
		return map[string]string{}
	}
	if m, err := loadExtJSON(ctx, d, extKeySSHRemovedLabels, map[string]string{}); err == nil && len(m) > 0 {
		return m
	}
	if list, err := loadExtJSON(ctx, d, extKeySSHRemovedLabels, []string{}); err == nil && len(list) > 0 {
		out := make(map[string]string, len(list))
		for _, lbl := range list {
			if lbl != "" {
				out[lbl] = lbl
			}
		}
		return out
	}
	return map[string]string{}
}

func (d *Daemon) sshLookupTarget(ctx context.Context, targetID string) (sshTargetRecord, bool, error) {
	targets, err := loadExtJSON(ctx, d, extKeySSHTargets, map[string]sshTargetRecord{})
	if err != nil {
		return sshTargetRecord{}, false, err
	}
	rec, ok := targets[targetID]
	return rec, ok, nil
}

func (d *Daemon) sshConnectTarget(
	ctx context.Context,
	id, overrideHost string,
	overridePort int,
	overrideUser, overrideIdentity, overrideKnownHosts string,
	timeout time.Duration,
) (*transport.SSHClient, sshTargetRecord, uint64, error) {
	st := d.extState()
	st.sshDialMu.Lock()
	defer st.sshDialMu.Unlock()

	var rec sshTargetRecord
	if id != "" {
		if loaded, ok, err := d.sshLookupTarget(ctx, id); err == nil && ok {
			rec = loaded
		}
	}

	host := extFirstNonEmpty(overrideHost, rec.Host)
	port := overridePort
	if port <= 0 {
		port = rec.Port
	}
	if port <= 0 {
		port = 22
	}
	user := extFirstNonEmpty(overrideUser, sshTargetUsername(rec))
	identityFile := extFirstNonEmpty(overrideIdentity, rec.IdentityFile)
	knownHosts := extFirstNonEmpty(overrideKnownHosts, rec.KnownHostsFile)

	if host == "" {
		return nil, rec, 0, fmt.Errorf("%w: targetId or host is required", contracts.ErrInvalidParams)
	}
	if id == "" {
		id = fmt.Sprintf("%s:%d", host, port)
	}

	// Reuse existing healthy connection if host/port match and no explicit override forces redial.
	if overrideHost == "" && overridePort <= 0 && overrideUser == "" && overrideIdentity == "" {
		st.mu.Lock()
		existing := st.sshClients[id]
		existingGen := st.sshConnGen[id]
		st.mu.Unlock()
		if existing != nil {
			select {
			case <-existing.Done():
				// Connection closed; fall through to redial.
			default:
				if d.hostMgr != nil {
					d.hostMgr.SetStatus(id, transport.HostStatusConnected, nil)
				}
				return existing, rec, existingGen, nil
			}
		}
	}

	if d.hostMgr != nil {
		d.hostMgr.SetStatus(id, transport.HostStatusConnecting, nil)
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	dialOpts := buildSSHDialOptions(host, port, user, identityFile, knownHosts, timeout)
	client, err := transport.DialSSH(ctx, dialOpts)
	if err != nil {
		st.mu.Lock()
		st.sshLastErr[id] = err.Error()
		st.mu.Unlock()
		if d.hostMgr != nil {
			d.hostMgr.SetStatus(id, transport.HostStatusReconnectFailed, err)
		}
		return nil, rec, 0, err
	}

	fwdMgr := transport.NewPortForwardManager(client, transport.NewSavedForwardRegistry())
	gen := uint64(0)
	if d.hostMgr != nil {
		gen = d.hostMgr.Register(id, client)
	}
	if gen == 0 {
		gen = 1
	}

	st.mu.Lock()
	oldClient := st.sshClients[id]
	oldFwd := st.sshPortForwards[id]
	st.sshClients[id] = client
	st.sshPortForwards[id] = fwdMgr
	st.sshConnGen[id] = gen
	delete(st.sshLastErr, id)
	if oldFwd != nil {
		for extID, ref := range st.forwardByExternalID {
			if ref.mgr == oldFwd {
				delete(st.forwardByExternalID, extID)
			}
		}
	}
	st.mu.Unlock()

	if oldFwd != nil {
		oldFwd.CloseAll()
	}
	if oldClient != nil {
		_ = oldClient.Close()
	}

	// Watch for unexpected drop to keep HostManager status accurate.
	go func(tid string, c *transport.SSHClient) {
		<-c.Done()
		st.mu.Lock()
		isCurrent := st.sshClients[tid] == c
		if isCurrent {
			delete(st.sshClients, tid)
		}
		st.mu.Unlock()
		if isCurrent && d.hostMgr != nil {
			d.hostMgr.SetStatus(tid, transport.HostStatusDisconnected, nil)
		}
	}(id, client)

	return client, rec, gen, nil
}

func (d *Daemon) sshGetOrConnect(ctx context.Context, targetID string) (*transport.SSHClient, sshTargetRecord, error) {
	if strings.TrimSpace(targetID) == "" {
		return nil, sshTargetRecord{}, fmt.Errorf("%w: targetId is required", contracts.ErrInvalidParams)
	}
	st := d.extState()
	st.mu.Lock()
	existing := st.sshClients[targetID]
	st.mu.Unlock()
	if existing != nil {
		select {
		case <-existing.Done():
		default:
			rec, _, _ := d.sshLookupTarget(ctx, targetID)
			return existing, rec, nil
		}
	}
	client, rec, _, err := d.sshConnectTarget(ctx, targetID, "", 0, "", "", "", 10*time.Second)
	if err != nil {
		return nil, rec, err
	}
	return client, rec, nil
}

func (d *Daemon) sshExecWithRetry(ctx context.Context, targetID, cmd string, stdin io.Reader) (transport.ExecResult, error) {
	client, _, err := d.sshGetOrConnect(ctx, targetID)
	if err != nil {
		return transport.ExecResult{}, err
	}
	res, err := client.Exec(ctx, cmd, stdin)
	if err == nil {
		return res, nil
	}
	// Only retry transport failures (not context cancellation and not stdin already consumed).
	if ctx.Err() != nil || stdin != nil {
		return res, err
	}
	d.disconnectSSHTarget(d.extState(), targetID)
	client, _, connErr := d.sshGetOrConnect(ctx, targetID)
	if connErr != nil {
		return transport.ExecResult{}, err
	}
	return client.Exec(ctx, cmd, nil)
}

func (d *Daemon) sshRunGitBytes(ctx context.Context, targetID, dir string, readOnly bool, maxBytes int, args ...string) ([]byte, string, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, "", fmt.Errorf("%w: worktreePath is required", contracts.ErrInvalidParams)
	}
	runCtx, cancel := context.WithTimeout(ctx, wsGitTimeout)
	defer cancel()

	var b strings.Builder
	b.WriteString("LC_ALL=C GIT_TERMINAL_PROMPT=0 ")
	if readOnly {
		b.WriteString("GIT_OPTIONAL_LOCKS=0 ")
	}
	b.WriteString("git -C ")
	b.WriteString(extShellQuote(dir))
	for _, a := range args {
		b.WriteByte(' ')
		b.WriteString(extShellQuote(a))
	}

	res, err := d.sshExecWithRetry(runCtx, targetID, b.String(), nil)
	if err != nil {
		return nil, "", fmt.Errorf("ssh git %s: %w", strings.Join(args, " "), err)
	}
	stderrStr := strings.TrimSpace(res.Stderr)
	if res.ExitCode != 0 {
		exitErr := &sshExitError{code: res.ExitCode, msg: stderrStr}
		if stderrStr != "" {
			return nil, stderrStr, fmt.Errorf("git %s: %w", strings.Join(args, " "), exitErr)
		}
		return nil, "", fmt.Errorf("git %s: %w", strings.Join(args, " "), exitErr)
	}
	outBytes := []byte(res.Stdout)
	if maxBytes > 0 && len(outBytes) > maxBytes {
		return nil, stderrStr, errGitBlobTooLarge
	}
	return outBytes, stderrStr, nil
}

// sshResolveSafePath cleans a relative path within a POSIX remote root and
// rejects any traversal escaping root.
func sshResolveSafePath(root, rel string) (string, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return "", fmt.Errorf("%w: root is required", contracts.ErrInvalidParams)
	}
	if strings.ContainsRune(root, 0) || strings.ContainsRune(rel, 0) {
		return "", fmt.Errorf("%w: NUL byte in path", contracts.ErrInvalidParams)
	}
	cleanRoot := path.Clean(root)
	rel = strings.TrimSpace(rel)
	if rel == "" || rel == "." {
		return cleanRoot, nil
	}
	if path.IsAbs(rel) {
		cleanAbs := path.Clean(rel)
		if cleanAbs == cleanRoot || strings.HasPrefix(cleanAbs, cleanRoot+"/") || (cleanRoot == "/" && strings.HasPrefix(cleanAbs, "/")) {
			return cleanAbs, nil
		}
		return "", fmt.Errorf("%w: path %q escapes root %q", workfs.ErrPathEscape, rel, cleanRoot)
	}
	joined := path.Clean(path.Join(cleanRoot, rel))
	if cleanRoot == "/" {
		if !strings.HasPrefix(joined, "/") {
			return "", fmt.Errorf("%w: path %q escapes root", workfs.ErrPathEscape, rel)
		}
		return joined, nil
	}
	if joined != cleanRoot && !strings.HasPrefix(joined, cleanRoot+"/") {
		return "", fmt.Errorf("%w: path %q escapes root %q", workfs.ErrPathEscape, rel, cleanRoot)
	}
	return joined, nil
}

type sshBrowseEntry struct {
	Name        string `json:"name"`
	IsDirectory bool   `json:"isDirectory"`
	IsDir       bool   `json:"isDir"`
	IsSymlink   bool   `json:"isSymlink"`
	IsGitRepo   bool   `json:"isGitRepo,omitempty"`
}

func (d *Daemon) sshBrowseDir(ctx context.Context, targetID, rawDir string, requireConnected bool) (string, []sshBrowseEntry, error) {
	var client *transport.SSHClient
	if requireConnected {
		if d.hostMgr == nil {
			return "", nil, fmt.Errorf("%w: host manager unavailable", contracts.ErrUnavailable)
		}
		var ok bool
		client, ok = d.hostMgr.Get(targetID)
		if !ok || client == nil {
			return "", nil, fmt.Errorf("%w: ssh target %q is not connected", contracts.ErrUnavailable, targetID)
		}
	} else {
		var err error
		client, _, err = d.sshGetOrConnect(ctx, targetID)
		if err != nil {
			return "", nil, err
		}
	}

	dirExpr := strings.TrimSpace(rawDir)
	var cdExpr string
	switch {
	case dirExpr == "" || dirExpr == "~" || dirExpr == "~/":
		cdExpr = `cd "$HOME"`
	case strings.HasPrefix(dirExpr, "~/"):
		sub := strings.TrimPrefix(dirExpr, "~/")
		cdExpr = `cd "$HOME/"` + extShellQuote(sub)
	default:
		cdExpr = `cd -- ` + extShellQuote(dirExpr)
	}

	// Single-roundtrip POSIX sh script: prints resolved path on line 1, then
	// tab-separated entries: name \t isDir(0/1) \t isSymlink(0/1) \t isGitRepo(0/1).
	script := cdExpr + ` && pwd -P && for e in * .*; do
  [ "$e" = "." ] || [ "$e" = ".." ] && continue
  [ -e "$e" ] || [ -L "$e" ] || continue
  d=0; [ -d "$e" ] && d=1
  l=0; [ -L "$e" ] && l=1
  g=0; [ "$d" = "1" ] && [ -e "$e/.git" ] && g=1
  printf '%s\t%s\t%s\t%s\n' "$e" "$d" "$l" "$g"
done`

	res, err := client.Exec(ctx, script, nil)
	if err != nil {
		return "", nil, err
	}
	if res.ExitCode != 0 {
		msg := strings.TrimSpace(res.Stderr)
		if msg == "" {
			msg = fmt.Sprintf("cannot access %q on %s", rawDir, targetID)
		}
		return "", nil, fmt.Errorf("%w: %s", contracts.ErrInvalidParams, msg)
	}
	lines := strings.Split(strings.TrimRight(res.Stdout, "\n"), "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) == "" {
		return "", nil, fmt.Errorf("empty pwd response from %s", targetID)
	}
	resolvedPath := strings.TrimSpace(lines[0])
	entries := make([]sshBrowseEntry, 0, len(lines)-1)
	for _, line := range lines[1:] {
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) < 3 {
			continue
		}
		isDir := parts[1] == "1"
		isLink := parts[2] == "1"
		isGit := len(parts) >= 4 && parts[3] == "1"
		entries = append(entries, sshBrowseEntry{
			Name:        parts[0],
			IsDirectory: isDir,
			IsDir:       isDir,
			IsSymlink:   isLink,
			IsGitRepo:   isGit,
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		return wsCompareDirEntry(entries[i].Name, entries[i].IsDirectory, entries[j].Name, entries[j].IsDirectory) < 0
	})
	return resolvedPath, entries, nil
}

type sshFileStat struct {
	Path        string
	Size        int64
	IsDirectory bool
	MtimeMs     int64
	Mode        uint32
}

func (d *Daemon) sshFSStat(ctx context.Context, targetID, root, rel string) (sshFileStat, error) {
	safe, err := sshResolveSafePath(root, rel)
	if err != nil {
		return sshFileStat{}, err
	}
	// GNU stat on Linux (with POSIX fallback): size \t type \t mtime_sec \t mode_octal.
	cmd := `stat -Lc '%s	%F	%Y	%a' -- ` + extShellQuote(safe)
	res, err := d.sshExecWithRetry(ctx, targetID, cmd, nil)
	if err != nil {
		return sshFileStat{}, err
	}
	if res.ExitCode != 0 {
		return sshFileStat{}, os.ErrNotExist
	}
	parts := strings.Split(strings.TrimSpace(res.Stdout), "\t")
	if len(parts) < 4 {
		return sshFileStat{}, fmt.Errorf("unexpected remote stat output: %q", res.Stdout)
	}
	size, _ := strconv.ParseInt(parts[0], 10, 64)
	isDir := strings.Contains(strings.ToLower(parts[1]), "directory")
	mtimeSec, _ := strconv.ParseInt(parts[2], 10, 64)
	modeOct, _ := strconv.ParseUint(parts[3], 8, 32)
	return sshFileStat{
		Path:        safe,
		Size:        size,
		IsDirectory: isDir,
		MtimeMs:     mtimeSec * 1000,
		Mode:        uint32(modeOct),
	}, nil
}

func (d *Daemon) sshFSReadFile(ctx context.Context, targetID, root, rel string, maxBytes int64) ([]byte, sshFileStat, error) {
	st, err := d.sshFSStat(ctx, targetID, root, rel)
	if err != nil {
		return nil, sshFileStat{}, err
	}
	if st.IsDirectory {
		return nil, st, workfs.ErrNotRegularFile
	}
	if maxBytes > 0 && st.Size > maxBytes {
		return nil, st, workfs.ErrFileTooLarge
	}
	res, err := d.sshExecWithRetry(ctx, targetID, "base64 -w0 -- "+extShellQuote(st.Path), nil)
	if err != nil {
		return nil, st, err
	}
	if res.ExitCode != 0 {
		return nil, st, fmt.Errorf("remote read failed: %s", strings.TrimSpace(res.Stderr))
	}
	data, err := base64.StdEncoding.DecodeString(strings.TrimSpace(res.Stdout))
	if err != nil {
		return nil, st, err
	}
	return data, st, nil
}

func (d *Daemon) sshFSReadChunk(ctx context.Context, targetID, root, rel string, offset int64, maxBytes int) (map[string]any, error) {
	st, err := d.sshFSStat(ctx, targetID, root, rel)
	if err != nil {
		return nil, err
	}
	if st.IsDirectory {
		return nil, workfs.ErrNotRegularFile
	}
	if offset < 0 {
		offset = 0
	}
	if maxBytes <= 0 {
		maxBytes = 256 * 1024
	}
	if maxBytes > wsDefaultMaxWriteBytes {
		maxBytes = wsDefaultMaxWriteBytes
	}
	var data []byte
	if offset < st.Size {
		cmd := fmt.Sprintf("dd if=%s bs=1 skip=%d count=%d status=none | base64 -w0",
			extShellQuote(st.Path), offset, maxBytes)
		// For offsets aligned or large files, python3 slice is orders of magnitude faster than dd bs=1!
		fastCmd := fmt.Sprintf(
			`python3 -c "import sys,base64; f=open(sys.argv[1],'rb'); f.seek(int(sys.argv[2])); sys.stdout.write(base64.b64encode(f.read(int(sys.argv[3]))).decode())" %s %d %d 2>/dev/null || (%s)`,
			extShellQuote(st.Path), offset, maxBytes, cmd,
		)
		res, err := d.sshExecWithRetry(ctx, targetID, fastCmd, nil)
		if err != nil {
			return nil, err
		}
		if res.ExitCode != 0 {
			return nil, fmt.Errorf("remote readChunk failed: %s", strings.TrimSpace(res.Stderr))
		}
		data, err = base64.StdEncoding.DecodeString(strings.TrimSpace(res.Stdout))
		if err != nil {
			return nil, err
		}
	}
	nextOffset := offset + int64(len(data))
	eof := nextOffset >= st.Size
	isBin := wsIsBinaryBytes(data)
	resp := map[string]any{
		"path":          st.Path,
		"offset":        offset,
		"nextOffset":    nextOffset,
		"totalSize":     st.Size,
		"size":          st.Size,
		"mtime":         st.MtimeMs,
		"bytesRead":     len(data),
		"contentBase64": base64.StdEncoding.EncodeToString(data),
		"eof":           eof,
		"isBinary":      isBin,
		"truncated":     !eof,
	}
	if !isBin {
		resp["content"] = string(data)
	}
	return resp, nil
}

func (d *Daemon) sshFSWriteFile(ctx context.Context, targetID, root, rel string, data []byte, createOnly, appendMode bool) (string, error) {
	safe, err := sshResolveSafePath(root, rel)
	if err != nil {
		return "", err
	}
	parent := path.Dir(safe)
	var cmd string
	switch {
	case createOnly:
		cmd = fmt.Sprintf(`mkdir -p -- %s && (set -C; base64 -d > %s)`, extShellQuote(parent), extShellQuote(safe))
	case appendMode:
		cmd = fmt.Sprintf(`mkdir -p -- %s && base64 -d >> %s`, extShellQuote(parent), extShellQuote(safe))
	default:
		tmp := safe + ".orca-tmp.$$"
		cmd = fmt.Sprintf(`mkdir -p -- %s && base64 -d > %s && mv -f -- %s %s`,
			extShellQuote(parent), extShellQuote(tmp), extShellQuote(tmp), extShellQuote(safe))
	}
	encoded := base64.StdEncoding.EncodeToString(data)
	res, err := d.sshExecWithRetry(ctx, targetID, cmd, strings.NewReader(encoded))
	if err != nil {
		return "", err
	}
	if res.ExitCode != 0 {
		msg := strings.TrimSpace(res.Stderr)
		if createOnly && strings.Contains(strings.ToLower(msg), "cannot overwrite") {
			return "", os.ErrExist
		}
		return "", fmt.Errorf("remote write failed: %s", msg)
	}
	return safe, nil
}

func (d *Daemon) sshFSWriteIfUnchanged(
	ctx context.Context,
	targetID, root, rel, content string,
	expectedMtimeMs int64,
	expectedSig string,
	hasPrecondition, allowMissing, requireLosslessUTF8 bool,
) (map[string]any, error) {
	if _, err := sshResolveSafePath(root, rel); err != nil {
		return nil, err
	}
	if hasPrecondition {
		existingBytes, _, rerr := d.sshFSReadFile(ctx, targetID, root, rel, wsDefaultMaxWriteBytes)
		if errors.Is(rerr, os.ErrNotExist) {
			if !allowMissing {
				return map[string]any{"ok": false, "diskConflict": "missing"}, nil
			}
		} else if rerr != nil {
			return nil, rerr
		} else {
			validUTF8 := utf8.Valid(existingBytes)
			if requireLosslessUTF8 && !validUTF8 {
				return map[string]any{"ok": false, "diskConflict": "not-utf8"}, nil
			}
			current := string(existingBytes)
			if validUTF8 && current == content && !strings.ContainsRune(current, '\uFFFD') {
				return map[string]any{"ok": true, "unchanged": true}, nil
			}
			if wsDiskBaselineSignature(current) != expectedSig {
				return map[string]any{"ok": false, "diskConflict": "changed"}, nil
			}
			if requireLosslessUTF8 && strings.ContainsRune(current, '\uFFFD') {
				return map[string]any{"ok": false, "diskConflict": "not-utf8"}, nil
			}
		}
	} else if expectedMtimeMs > 0 {
		if st, serr := d.sshFSStat(ctx, targetID, root, rel); serr == nil && st.MtimeMs != expectedMtimeMs {
			return nil, fmt.Errorf("%w: file modified on disk", contracts.ErrInvalidState)
		}
	}
	writtenPath, err := d.sshFSWriteFile(ctx, targetID, root, rel, []byte(content), false, false)
	if err != nil {
		return nil, err
	}
	return map[string]any{"ok": true, "path": writtenPath}, nil
}

func (d *Daemon) sshFSCreateDir(ctx context.Context, targetID, root, rel string, noClobber bool) (string, error) {
	safe, err := sshResolveSafePath(root, rel)
	if err != nil {
		return "", err
	}
	flag := "-p "
	if noClobber {
		flag = ""
	}
	res, err := d.sshExecWithRetry(ctx, targetID, "mkdir "+flag+"-- "+extShellQuote(safe), nil)
	if err != nil {
		return "", err
	}
	if res.ExitCode != 0 {
		return "", fmt.Errorf("remote mkdir failed: %s", strings.TrimSpace(res.Stderr))
	}
	return safe, nil
}

func (d *Daemon) sshFSDelete(ctx context.Context, targetID, root, rel string, recursive bool) (string, error) {
	safe, err := sshResolveSafePath(root, rel)
	if err != nil {
		return "", err
	}
	if safe == path.Clean(root) {
		return "", fmt.Errorf("%w: cannot delete worktree root", contracts.ErrInvalidParams)
	}
	cmd := "rm -- " + extShellQuote(safe)
	if recursive {
		cmd = "rm -rf -- " + extShellQuote(safe)
	}
	res, err := d.sshExecWithRetry(ctx, targetID, cmd, nil)
	if err != nil {
		return "", err
	}
	if res.ExitCode != 0 {
		return "", fmt.Errorf("remote delete failed: %s", strings.TrimSpace(res.Stderr))
	}
	return safe, nil
}

func (d *Daemon) sshFSRename(ctx context.Context, targetID, root, from, to string) (string, string, error) {
	src, err := sshResolveSafePath(root, from)
	if err != nil {
		return "", "", err
	}
	dst, err := sshResolveSafePath(root, to)
	if err != nil {
		return "", "", err
	}
	cmd := fmt.Sprintf("mkdir -p -- %s && mv -- %s %s", extShellQuote(path.Dir(dst)), extShellQuote(src), extShellQuote(dst))
	res, err := d.sshExecWithRetry(ctx, targetID, cmd, nil)
	if err != nil {
		return "", "", err
	}
	if res.ExitCode != 0 {
		return "", "", fmt.Errorf("remote rename failed: %s", strings.TrimSpace(res.Stderr))
	}
	return src, dst, nil
}

func (d *Daemon) sshFSCopy(ctx context.Context, targetID, root, from, to string) (string, string, error) {
	src, err := sshResolveSafePath(root, from)
	if err != nil {
		return "", "", err
	}
	dst, err := sshResolveSafePath(root, to)
	if err != nil {
		return "", "", err
	}
	cmd := fmt.Sprintf("mkdir -p -- %s && cp -R -- %s %s", extShellQuote(path.Dir(dst)), extShellQuote(src), extShellQuote(dst))
	res, err := d.sshExecWithRetry(ctx, targetID, cmd, nil)
	if err != nil {
		return "", "", err
	}
	if res.ExitCode != 0 {
		return "", "", fmt.Errorf("remote copy failed: %s", strings.TrimSpace(res.Stderr))
	}
	return src, dst, nil
}

func (d *Daemon) sshFSListAll(ctx context.Context, targetID, root string, limit int, excludePrefixes []string) ([]string, error) {
	cleanRoot := path.Clean(root)
	if limit <= 0 || limit > wsMaxListAllEntries {
		limit = wsMaxListAllEntries
	}
	// Prefer git ls-files when inside a git repo, fall back to find.
	cmd := fmt.Sprintf(`cd -- %s && (git ls-files --cached --others --exclude-standard 2>/dev/null || find . -maxdepth 8 \( -name .git -o -name .jj -o -name node_modules \) -prune -o -type f -print | sed 's|^\./||')`, extShellQuote(cleanRoot))
	res, err := d.sshExecWithRetry(ctx, targetID, cmd, nil)
	if err != nil {
		return nil, err
	}
	paths := make([]string, 0)
	for _, line := range strings.Split(res.Stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line == ".git" || line == ".jj" {
			continue
		}
		excluded := false
		for _, prefix := range excludePrefixes {
			if line == prefix || strings.HasPrefix(line, prefix+"/") {
				excluded = true
				break
			}
		}
		if excluded {
			continue
		}
		paths = append(paths, line)
		if len(paths) >= limit {
			break
		}
	}
	return paths, nil
}

func (d *Daemon) sshFSListMarkdown(ctx context.Context, targetID, root string) ([]map[string]any, error) {
	all, err := d.sshFSListAll(ctx, targetID, root, wsMaxListAllEntries, nil)
	if err != nil {
		return nil, err
	}
	cleanRoot := path.Clean(root)
	docs := make([]map[string]any, 0)
	for _, rel := range all {
		lower := strings.ToLower(rel)
		if strings.HasSuffix(lower, ".md") || strings.HasSuffix(lower, ".mdx") || strings.HasSuffix(lower, ".markdown") {
			base := path.Base(rel)
			ext := path.Ext(base)
			name := strings.TrimSuffix(base, ext)
			docs = append(docs, map[string]any{
				"filePath":     path.Join(cleanRoot, rel),
				"relativePath": rel,
				"basename":     base,
				"name":         name,
			})
		}
	}
	sort.Slice(docs, func(i, j int) bool {
		return docs[i]["relativePath"].(string) < docs[j]["relativePath"].(string)
	})
	return docs, nil
}

func (d *Daemon) sshFSSearchContent(ctx context.Context, targetID, root, query string, caseSensitive, wholeWord, useRegex bool, maxResults int) ([]map[string]any, int, bool, error) {
	if maxResults <= 0 {
		maxResults = 200
	}
	cleanRoot := path.Clean(root)
	flags := []string{"-rn", "--exclude-dir=.git", "--exclude-dir=node_modules", "-I"}
	if !caseSensitive {
		flags = append(flags, "-i")
	}
	if wholeWord {
		flags = append(flags, "-w")
	}
	if useRegex {
		flags = append(flags, "-E")
	} else {
		flags = append(flags, "-F")
	}
	cmd := fmt.Sprintf("cd -- %s && grep %s -- %s . 2>/dev/null | head -n %d",
		extShellQuote(cleanRoot), strings.Join(flags, " "), extShellQuote(query), maxResults+1)
	res, err := d.sshExecWithRetry(ctx, targetID, cmd, nil)
	if err != nil {
		return nil, 0, false, err
	}
	type matchDTO struct {
		Line        int    `json:"line"`
		Column      int    `json:"column"`
		MatchLength int    `json:"matchLength"`
		LineContent string `json:"lineContent"`
	}
	files := make([]map[string]any, 0)
	fileIdx := make(map[string]int)
	total := 0
	truncated := false
	qLower := strings.ToLower(query)
	for _, line := range strings.Split(res.Stdout, "\n") {
		if line == "" {
			continue
		}
		if total >= maxResults {
			truncated = true
			break
		}
		first := strings.IndexByte(line, ':')
		if first <= 0 {
			continue
		}
		rest := line[first+1:]
		second := strings.IndexByte(rest, ':')
		if second <= 0 {
			continue
		}
		rel := strings.TrimPrefix(line[:first], "./")
		lineNum, err := strconv.Atoi(rest[:second])
		if err != nil {
			continue
		}
		text := rest[second+1:]
		col := 1
		matchLen := len(query)
		if !useRegex {
			if caseSensitive {
				if idx := strings.Index(text, query); idx >= 0 {
					col = idx + 1
				}
			} else {
				if idx := strings.Index(strings.ToLower(text), qLower); idx >= 0 {
					col = idx + 1
				}
			}
		}
		absPath := path.Join(cleanRoot, rel)
		idx, ok := fileIdx[absPath]
		if !ok {
			idx = len(files)
			fileIdx[absPath] = idx
			files = append(files, map[string]any{
				"filePath":     absPath,
				"relativePath": rel,
				"matches":      []matchDTO{},
				"matchCount":   0,
			})
		}
		ms := files[idx]["matches"].([]matchDTO)
		ms = append(ms, matchDTO{
			Line:        lineNum,
			Column:      col,
			MatchLength: matchLen,
			LineContent: text,
		})
		files[idx]["matches"] = ms
		files[idx]["matchCount"] = len(ms)
		total++
	}
	return files, total, truncated, nil
}

func (d *Daemon) sshFSPathsExist(ctx context.Context, targetID, root string, paths []string) (map[string]bool, error) {
	exists := make(map[string]bool, len(paths))
	if len(paths) == 0 {
		return exists, nil
	}
	var b strings.Builder
	for i, target := range paths {
		p := target
		if root != "" {
			safe, err := sshResolveSafePath(root, target)
			if err != nil {
				exists[target] = false
				continue
			}
			p = safe
		}
		if i > 0 {
			b.WriteString("; ")
		}
		b.WriteString(fmt.Sprintf(`[ -e %s ] && echo "%d=1" || echo "%d=0"`, extShellQuote(p), i, i))
	}
	res, err := d.sshExecWithRetry(ctx, targetID, b.String(), nil)
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(res.Stdout, "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok {
			continue
		}
		if idx, err := strconv.Atoi(k); err == nil && idx >= 0 && idx < len(paths) {
			exists[paths[idx]] = v == "1"
		}
	}
	return exists, nil
}

// wsRepoConnectionID returns the SSH target ID (e.g. "iks") owning repoID, or "" for local repos.
func (d *Daemon) wsRepoConnectionID(ctx context.Context, repoID string) string {
	repoID = strings.TrimSpace(repoID)
	if repoID == "" {
		return ""
	}
	if raw, ok := wsStatesByDaemon.Load(d); ok {
		ws := raw.(*workspaceDomainState)
		ws.ensureLoaded(ctx)
		ws.mu.Lock()
		connID := ws.repoMeta[repoID].ConnectionID
		ws.mu.Unlock()
		if connID != "" {
			return connID
		}
	}
	if d.store != nil {
		if rec, ok, err := d.store.GetRepo(ctx, repoID); err == nil && ok {
			meta := wsReadJSONObject(rec.MetaJSON)
			if s, ok := meta["connectionId"].(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

// wsConnectionIDForPath checks if a directory path belongs to any stored SSH repo or worktree.
func (d *Daemon) wsConnectionIDForPath(ctx context.Context, dirPath string) string {
	dirPath = strings.TrimSpace(dirPath)
	if dirPath == "" || d.store == nil {
		return ""
	}
	norm := path.Clean(dirPath)
	if repos, err := d.store.ListRepos(ctx); err == nil {
		for _, r := range repos {
			connID := d.wsRepoConnectionID(ctx, r.ID)
			if connID == "" || r.Path == "" {
				continue
			}
			rp := path.Clean(r.Path)
			if norm == rp || strings.HasPrefix(norm, rp+"/") {
				return connID
			}
		}
	}
	if wts, err := d.store.ListWorktrees(ctx, ""); err == nil {
		for _, w := range wts {
			if w.Path == "" {
				continue
			}
			wp := path.Clean(w.Path)
			if norm == wp || strings.HasPrefix(norm, wp+"/") {
				if connID := d.wsRepoConnectionID(ctx, w.RepoID); connID != "" {
					return connID
				}
			}
		}
	}
	return ""
}

// wsResolveWorktreeHost resolves a direct path or worktree selector to its
// filesystem path and optional SSH connection ID. For SSH worktrees, local
// os.Stat checks are skipped so remote paths (e.g. /home/code/...) resolve cleanly.
func (d *Daemon) wsResolveWorktreeHost(ctx context.Context, direct, worktreeRef, missingErr string) (string, string, error) {
	if direct != "" {
		return direct, d.wsConnectionIDForPath(ctx, direct), nil
	}
	rawRef := strings.TrimSpace(worktreeRef)
	if rawRef == "" {
		return "", "", fmt.Errorf("%w: %s", contracts.ErrInvalidParams, missingErr)
	}
	if strings.HasPrefix(rawRef, "path:") {
		trimmedPath := strings.TrimSpace(strings.TrimPrefix(rawRef, "path:"))
		if trimmedPath == "" || strings.ContainsRune(trimmedPath, 0) {
			return "", "", fmt.Errorf("%w: %s", contracts.ErrInvalidParams, missingErr)
		}
		cleanPath := path.Clean(trimmedPath)
		if d.store != nil {
			if rows, err := d.store.ListWorktrees(ctx, ""); err == nil {
				for _, row := range rows {
					if row.Path != "" && path.Clean(row.Path) == cleanPath {
						return row.Path, d.wsRepoConnectionID(ctx, row.RepoID), nil
					}
				}
			}
		}
		if connID := d.wsConnectionIDForPath(ctx, cleanPath); connID != "" {
			return cleanPath, connID, nil
		}
		if fi, err := os.Stat(cleanPath); err == nil && fi.IsDir() {
			return cleanPath, "", nil
		}
		return "", "", fmt.Errorf("%w: unknown worktree %q", contracts.ErrInvalidParams, rawRef)
	}

	hasIDPrefix := strings.HasPrefix(rawRef, "id:")
	idRef := wsStripIDPrefix(rawRef)
	if folderID, isFolder := wsNormalizeFolderWorkspaceID(idRef); isFolder {
		if fw, ok := d.wsLookupFolderWorkspace(ctx, folderID); ok {
			return fw.FolderPath, d.wsConnectionIDForPath(ctx, fw.FolderPath), nil
		}
		return "", "", fmt.Errorf("%w: unknown worktree %q", contracts.ErrInvalidParams, rawRef)
	}
	if d.store != nil && idRef != "" {
		if rows, err := d.store.ListWorktrees(ctx, ""); err == nil {
			normRef := path.Clean(idRef)
			for _, row := range rows {
				if row.ID == idRef && row.Path != "" {
					return row.Path, d.wsRepoConnectionID(ctx, row.RepoID), nil
				}
				if !hasIDPrefix && row.Path != "" && path.Clean(row.Path) == normRef {
					return row.Path, d.wsRepoConnectionID(ctx, row.RepoID), nil
				}
			}
		}
	}
	if d.worktrees != nil && idRef != "" {
		if rec, err := d.worktrees.Get(idRef); err == nil && rec.Path != "" {
			return rec.Path, d.wsConnectionIDForPath(ctx, rec.Path), nil
		}
	}
	// Synthetic IDs: "<repoID>::<wtPath>" (may be remote SSH path!).
	if idx := strings.Index(idRef, "::"); idx > 0 {
		repoID := strings.TrimSpace(idRef[:idx])
		wtPath := strings.TrimSpace(idRef[idx+2:])
		if repoID != "" && wtPath != "" {
			if connID := d.wsRepoConnectionID(ctx, repoID); connID != "" {
				return wtPath, connID, nil
			}
		}
	}
	if repoID, wtPath, ok := d.wsResolveSyntheticWorktree(ctx, idRef); ok {
		return wtPath, d.wsRepoConnectionID(ctx, repoID), nil
	}
	if !hasIDPrefix {
		if connID := d.wsConnectionIDForPath(ctx, rawRef); connID != "" {
			return rawRef, connID, nil
		}
		if fi, err := os.Stat(rawRef); err == nil && fi.IsDir() {
			return rawRef, "", nil
		}
	}
	return "", "", fmt.Errorf("%w: unknown worktree %q", contracts.ErrInvalidParams, rawRef)
}

// sshTerminalCommand builds the OpenSSH command & args to spawn an interactive
// PTY session on targetID inside remoteCwd.
func (d *Daemon) sshTerminalCommand(ctx context.Context, targetID, remoteCwd, command string, args []string) (string, []string, error) {
	rec, ok, err := d.sshLookupTarget(ctx, targetID)
	if err != nil {
		return "", nil, err
	}
	if !ok {
		return "", nil, fmt.Errorf("%w: ssh target %q not found", contracts.ErrInvalidParams, targetID)
	}
	sshBin, err := exec.LookPath("ssh")
	if err != nil {
		return "", nil, fmt.Errorf("%w: ssh binary not found on host", contracts.ErrUnavailable)
	}

	sshArgs := []string{
		"-tt",
		"-o", "ServerAliveInterval=30",
		"-o", "ServerAliveCountMax=4",
		"-o", "ConnectTimeout=10",
		"-o", "StrictHostKeyChecking=accept-new",
	}
	if rec.ConfigHost != "" {
		sshArgs = append(sshArgs, rec.ConfigHost)
	} else {
		port := rec.Port
		if port <= 0 {
			port = 22
		}
		sshArgs = append(sshArgs, "-p", strconv.Itoa(port))
		if idFile := expandSSHPath(rec.IdentityFile); idFile != "" {
			sshArgs = append(sshArgs, "-i", idFile, "-o", "IdentitiesOnly=yes")
		}
		if rec.JumpHost != "" {
			sshArgs = append(sshArgs, "-J", rec.JumpHost)
		}
		dest := rec.Host
		if user := sshTargetUsername(rec); user != "" {
			dest = user + "@" + rec.Host
		}
		sshArgs = append(sshArgs, dest)
	}

	var remoteCmd strings.Builder
	if strings.TrimSpace(remoteCwd) != "" {
		remoteCmd.WriteString("cd -- ")
		remoteCmd.WriteString(extShellQuote(remoteCwd))
		remoteCmd.WriteString(" && ")
	}
	if strings.TrimSpace(command) != "" {
		remoteCmd.WriteString("exec ")
		remoteCmd.WriteString(extShellQuote(command))
		for _, a := range args {
			remoteCmd.WriteByte(' ')
			remoteCmd.WriteString(extShellQuote(a))
		}
	} else {
		remoteCmd.WriteString(`exec "${SHELL:-/bin/bash}" -l`)
	}
	sshArgs = append(sshArgs, remoteCmd.String())
	return sshBin, sshArgs, nil
}

// sshReadWorkingTreeFile reads a file from an SSH worktree for git.diff.
func (d *Daemon) sshReadWorkingTreeFile(ctx context.Context, targetID, wtPath, relPath string) (wsGitDiffBlob, error) {
	data, st, err := d.sshFSReadFile(ctx, targetID, wtPath, relPath, wsMaxGitDiffBlobBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, workfs.ErrNotRegularFile) {
			return wsGitDiffBlob{exists: false}, nil
		}
		if errors.Is(err, workfs.ErrFileTooLarge) {
			return wsGitDiffBlob{exists: true, isBinary: true, tooLarge: true}, nil
		}
		return wsGitDiffBlob{}, err
	}
	_ = st
	return wsGitDiffBlob{data: data, exists: true, isBinary: wsIsBinaryBytes(data)}, nil
}

// Helper to suppress unused bytes import warning if any.
var _ = bytes.NewBuffer
