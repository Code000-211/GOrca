package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	appdaemon "github.com/Code000-211/GORCA/internal/app/daemon"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

// parseGlobalFlags parses leading global flags (and trailing --json) without
// breaking subcommand-specific flags.
func parseGlobalFlags(args []string, cfg *ClientConfig, out *OutputWriter) ([]string, error) {
	var rest []string
	i := 0
	for i < len(args) {
		a := args[i]
		if a == "--" {
			rest = append(rest, args[i:]...)
			break
		}
		if strings.HasPrefix(a, "--") {
			name, val, hasEq := strings.Cut(a, "=")
			consumeVal := func() (string, error) {
				if hasEq {
					return val, nil
				}
				if i+1 >= len(args) {
					return "", newCLIError("invalid_params", fmt.Sprintf("flag %s requires a value", name), ExitUsage, contracts.ErrInvalidParams)
				}
				i++
				return args[i], nil
			}
			switch name {
			case "--json":
				if hasEq {
					out.JSON = val == "true" || val == "1"
				} else {
					out.JSON = true
				}
				i++
				continue
			case "--data-root", "--data-dir":
				v, err := consumeVal()
				if err != nil {
					return nil, err
				}
				cfg.DataRoot = v
				i++
				continue
			case "--profile":
				v, err := consumeVal()
				if err != nil {
					return nil, err
				}
				if err := validateProfileName(v); err != nil {
					return nil, err
				}
				cfg.Profile = v
				cfg.DataRoot = filepath.Join(appdaemon.DefaultDataRoot(), "profiles", v)
				i++
				continue
			case "--socket":
				v, err := consumeVal()
				if err != nil {
					return nil, err
				}
				cfg.SocketPath = v
				i++
				continue
			case "--remote", "--host":
				v, err := consumeVal()
				if err != nil {
					return nil, err
				}
				cfg.RemoteURL = v
				i++
				continue
			case "--pairing-code":
				v, err := consumeVal()
				if err != nil {
					return nil, err
				}
				cfg.PairingCode = v
				i++
				continue
			case "--environment":
				v, err := consumeVal()
				if err != nil {
					return nil, err
				}
				cfg.Environment = v
				i++
				continue
			case "--auth-token":
				v, err := consumeVal()
				if err != nil {
					return nil, err
				}
				cfg.AuthToken = v
				i++
				continue
			case "--timeout":
				v, err := consumeVal()
				if err != nil {
					return nil, err
				}
				d, err := time.ParseDuration(v)
				if err != nil {
					return nil, newCLIError("invalid_params", fmt.Sprintf("invalid --timeout %q: %v", v, err), ExitUsage, contracts.ErrInvalidParams)
				}
				cfg.Timeout = d
				i++
				continue
			}
		}
		rest = append(rest, a)
		i++
	}
	return rest, nil
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	cfg := ClientConfig{
		DataRoot: appdaemon.DefaultDataRoot(),
		Timeout:  30 * time.Second,
	}
	out := OutputWriter{
		Stdout: stdout,
		Stderr: stderr,
	}

	rest, err := parseGlobalFlags(args, &cfg, &out)
	if err != nil {
		return out.WriteError(err)
	}
	if len(rest) == 0 {
		printUsage(stdout)
		return ExitOK
	}

	cmd := rest[0]
	cmdArgs := rest[1:]

	switch cmd {
	case "help", "-h", "--help":
		printUsage(stdout)
		return ExitOK
	case "version", "-v", "--version":
		info := map[string]any{
			"cli":             "orca",
			"version":         appdaemon.Version,
			"protocolVersion": contracts.RuntimeProtocolVersion,
			"minClient":       contracts.MinCompatibleRuntimeClientVersion,
			"minServer":       contracts.MinCompatibleRuntimeServerVersion,
		}
		if err := out.WriteResult(info); err != nil {
			return out.WriteError(err)
		}
		return ExitOK
	case "agent-context":
		// agent-context is always deterministic machine-readable JSON.
		schema := BuildAgentContext(appdaemon.Version)
		raw, mErr := json.MarshalIndent(schema, "", "  ")
		if mErr != nil {
			return out.WriteError(mErr)
		}
		_, _ = fmt.Fprintf(stdout, "%s\n", raw)
		return ExitOK
	case "serve":
		return runServe(cmdArgs, cfg, out)
	case "call":
		return runRawCall(cmdArgs, cfg, stdin, out)
	case "places":
		return runPlaces(cmdArgs, cfg, out)
	case "things":
		return runThings(cmdArgs, cfg, out)
	case "roles":
		return runRoles(cmdArgs, cfg, out)
	case "widget":
		return runWidget(cmdArgs, cfg, stdin, out)
	}

	group, ok := findGroup(cmd)
	if !ok {
		return out.WriteError(newCLIError(
			"unknown_command",
			fmt.Sprintf("unknown command %q; run `orca help` or `orca agent-context`", cmd),
			ExitUsage,
			contracts.ErrInvalidParams,
		))
	}

	return runGroup(group, cmdArgs, cfg, stdin, out)
}

func runRawCall(args []string, cfg ClientConfig, stdin io.Reader, out OutputWriter) int {
	if len(args) == 0 {
		return out.WriteError(newCLIError("invalid_params", "usage: orca call <method> [--params <json>|--params-file <path>]", ExitUsage, contracts.ErrInvalidParams))
	}
	method := args[0]
	params, err := parseCommonParams(args[1:], stdin, nil)
	if err != nil {
		return out.WriteError(err)
	}
	client := NewClient(cfg)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	res, err := client.Call(ctx, method, params)
	if err != nil {
		return out.WriteError(err)
	}
	if err := out.WriteResult(res); err != nil {
		return out.WriteError(err)
	}
	return ExitOK
}

func runGroup(group CommandGroup, args []string, cfg ClientConfig, stdin io.Reader, out OutputWriter) int {
	// Default subcommands for convenience.
	subName := ""
	subArgs := args
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		if len(group.Subcommands) > 0 {
			subName = group.Subcommands[0].Name
		}
	} else {
		subName = args[0]
		subArgs = args[1:]
	}

	sub, ok := findSubcommand(group, subName)
	if !ok {
		return out.WriteError(newCLIError(
			"unknown_subcommand",
			fmt.Sprintf("unknown subcommand %q for %s", subName, group.Name),
			ExitUsage,
			contracts.ErrInvalidParams,
		))
	}

	if sub.RPCMethod == "" {
		return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("%s %s has no RPC binding", group.Name, sub.Name), ExitUsage, contracts.ErrInvalidParams))
	}

	var extra map[string]any
	switch group.Name + "." + sub.Name {
	case "status.get":
		extra = map[string]any{
			"clientProtocolVersion": contracts.RuntimeProtocolVersion,
			"clientCapabilities":    DefaultClientCapabilities,
		}
	case "status.probe":
		extra = map[string]any{"probe": true}
	case "repo.create", "repo.add":
		m, rem, err := extractFlags(subArgs, []string{"id", "name", "path"})
		if err != nil {
			return out.WriteError(err)
		}
		subArgs = rem
		extra = map[string]any{}
		if v := m["id"]; v != "" {
			extra["id"] = v
		}
		if v := m["name"]; v != "" {
			extra["name"] = v
		}
		if v := m["path"]; v != "" {
			extra["path"] = v
		}
	case "repo.show", "repo.rm", "worktree.show", "worktree.rm", "worktree.archive", "worktree.restore", "worktree.activate":
		m, rem, err := extractFlags(subArgs, []string{"id", "repo-id", "repo"})
		if err != nil {
			return out.WriteError(err)
		}
		subArgs = rem
		extra = map[string]any{}
		if v := m["id"]; v != "" {
			extra["id"] = v
		}
		if v := m["repo-id"]; v != "" {
			extra["repoId"] = v
		} else if v := m["repo"]; v != "" {
			extra["repoId"] = v
		}
	case "worktree.list":
		m, rem, err := extractFlags(subArgs, []string{"repo-id", "repo"})
		if err != nil {
			return out.WriteError(err)
		}
		subArgs = rem
		if v := m["repo-id"]; v != "" {
			extra = map[string]any{"repoId": v}
		} else if v := m["repo"]; v != "" {
			extra = map[string]any{"repoId": v}
		}
	case "worktree.create":
		m, rem, err := extractFlags(subArgs, []string{"id", "path", "branch"})
		if err != nil {
			return out.WriteError(err)
		}
		subArgs = rem
		extra = map[string]any{}
		if v := m["id"]; v != "" {
			extra["id"] = v
		}
		if v := m["path"]; v != "" {
			extra["path"] = v
		}
		if v := m["branch"]; v != "" {
			extra["branch"] = v
		}
	case "terminal.create":
		m, rem, err := extractFlags(subArgs, []string{"id", "session-id", "cwd", "shell", "command", "cols", "rows", "worktree-id"})
		if err != nil {
			return out.WriteError(err)
		}
		subArgs = rem
		extra = map[string]any{}
		if sid := firstNonEmpty(m["session-id"], m["id"]); sid != "" {
			extra["sessionId"] = sid
			extra["id"] = sid
		}
		if v := m["cwd"]; v != "" {
			extra["cwd"] = v
		}
		if v := m["shell"]; v != "" {
			extra["shell"] = v
		}
		if v := m["command"]; v != "" {
			extra["command"] = v
		}
		if v := m["worktree-id"]; v != "" {
			extra["worktreeId"] = v
		}
		if v := m["cols"]; v != "" {
			n, pErr := strconv.ParseUint(v, 10, 16)
			if pErr != nil || n == 0 {
				return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --cols %q: expected positive uint16", v), ExitUsage, contracts.ErrInvalidParams))
			}
			extra["cols"] = uint16(n)
		}
		if v := m["rows"]; v != "" {
			n, pErr := strconv.ParseUint(v, 10, 16)
			if pErr != nil || n == 0 {
				return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --rows %q: expected positive uint16", v), ExitUsage, contracts.ErrInvalidParams))
			}
			extra["rows"] = uint16(n)
		}
	case "terminal.send":
		m, rem, err := extractFlags(subArgs, []string{"id", "session-id", "text", "data", "incarnation-id"})
		if err != nil {
			return out.WriteError(err)
		}
		subArgs = rem
		extra = map[string]any{}
		if sid := firstNonEmpty(m["session-id"], m["id"]); sid != "" {
			extra["sessionId"] = sid
			extra["id"] = sid
		}
		if v, ok := m["data"]; ok && v != "" {
			extra["data"] = v
		} else if v := m["text"]; v != "" {
			extra["data"] = v
		}
		if v := m["incarnation-id"]; v != "" {
			n, pErr := strconv.ParseUint(v, 10, 64)
			if pErr != nil {
				return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --incarnation-id %q: %v", v, pErr), ExitUsage, contracts.ErrInvalidParams))
			}
			extra["incarnationId"] = n
		}
	case "terminal.attach":
		return runTerminalAttach(subArgs, cfg, out)
	case "terminal.read", "terminal.stop", "terminal.close", "terminal.focus", "terminal.resize":
		m, rem, err := extractFlags(subArgs, []string{"id", "session-id", "incarnation-id", "after-seq", "timeout-ms", "client-id", "role", "cols", "rows"})
		if err != nil {
			return out.WriteError(err)
		}
		subArgs = rem
		extra = map[string]any{}
		if sid := firstNonEmpty(m["session-id"], m["id"]); sid != "" {
			extra["sessionId"] = sid
			extra["id"] = sid
		}
		if v := m["incarnation-id"]; v != "" {
			n, pErr := strconv.ParseUint(v, 10, 64)
			if pErr != nil {
				return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --incarnation-id %q: %v", v, pErr), ExitUsage, contracts.ErrInvalidParams))
			}
			extra["incarnationId"] = n
		}
		if sub.Name == "read" {
			if v := m["after-seq"]; v != "" {
				n, pErr := strconv.ParseUint(v, 10, 64)
				if pErr != nil {
					return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --after-seq %q: %v", v, pErr), ExitUsage, contracts.ErrInvalidParams))
				}
				extra["afterSeq"] = n
			}
			if v := m["timeout-ms"]; v != "" {
				n, pErr := strconv.Atoi(v)
				if pErr != nil || n < 0 {
					return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --timeout-ms %q: expected non-negative int", v), ExitUsage, contracts.ErrInvalidParams))
				}
				extra["timeoutMs"] = n
			}
		}
		if sub.Name == "focus" || sub.Name == "resize" {
			if v := m["client-id"]; v != "" {
				extra["clientId"] = v
			}
		}
		if sub.Name == "focus" && m["role"] != "" {
			extra["role"] = m["role"]
		}
		if sub.Name == "resize" {
			if v := m["cols"]; v != "" {
				n, pErr := strconv.ParseUint(v, 10, 16)
				if pErr != nil || n == 0 {
					return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --cols %q: expected positive uint16", v), ExitUsage, contracts.ErrInvalidParams))
				}
				extra["cols"] = uint16(n)
			}
			if v := m["rows"]; v != "" {
				n, pErr := strconv.ParseUint(v, 10, 16)
				if pErr != nil || n == 0 {
					return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --rows %q: expected positive uint16", v), ExitUsage, contracts.ErrInvalidParams))
				}
				extra["rows"] = uint16(n)
			}
		}
	case "terminal.agent-status":
		m, rem, err := extractFlags(subArgs, []string{"pane-key", "id", "session-id"})
		if err != nil {
			return out.WriteError(err)
		}
		subArgs = rem
		if pk := firstNonEmpty(m["pane-key"], m["session-id"], m["id"]); pk != "" {
			extra = map[string]any{"paneKey": pk}
		}
	case "file.read", "file.stat", "file.list":
		m, rem, err := extractFlags(subArgs, []string{"root", "path", "rel-path"})
		if err != nil {
			return out.WriteError(err)
		}
		subArgs = rem
		root := m["root"]
		target := firstNonEmpty(m["rel-path"], m["path"])
		if root == "" {
			if target != "" && filepath.IsAbs(target) {
				abs := filepath.Clean(target)
				if sub.Name == "list" {
					root = abs
					target = "."
				} else {
					root = filepath.Dir(abs)
					target = filepath.Base(abs)
				}
			} else if target != "" || sub.Name == "list" {
				cwd, cwdErr := os.Getwd()
				if cwdErr != nil {
					return out.WriteError(newCLIError("io_error", fmt.Sprintf("resolve cwd: %v", cwdErr), ExitError, cwdErr))
				}
				root = cwd
				if target == "" && sub.Name == "list" {
					target = "."
				}
			}
		} else if target == "" && sub.Name == "list" {
			target = "."
		}
		if root != "" || target != "" {
			extra = map[string]any{}
			if root != "" {
				extra["root"] = root
			}
			if target != "" {
				extra["path"] = target
			}
		}
	case "server.stop", "server.cancel-stop":
		m, rem, err := extractFlags(subArgs, []string{"receipt-id", "receipt"})
		if err != nil {
			return out.WriteError(err)
		}
		subArgs = rem
		if v := m["receipt-id"]; v != "" {
			extra = map[string]any{"receiptId": v}
		} else if v := m["receipt"]; v != "" {
			extra = map[string]any{"receiptId": v}
		}
	}

	params, err := parseCommonParams(subArgs, stdin, extra)
	if err != nil {
		return out.WriteError(err)
	}

	client := NewClient(cfg)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	res, err := client.Call(ctx, sub.RPCMethod, params)
	if err != nil {
		return out.WriteError(err)
	}
	if err := out.WriteResult(res); err != nil {
		return out.WriteError(err)
	}
	return ExitOK
}

// extractFlags extracts known --key value flags and leaves unknown flags untouched.
func extractFlags(args []string, keys []string) (map[string]string, []string, error) {
	allowed := make(map[string]bool, len(keys))
	for _, k := range keys {
		allowed[k] = true
	}
	vals := make(map[string]string)
	var rest []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if !strings.HasPrefix(a, "--") {
			rest = append(rest, a)
			continue
		}
		name, val, hasEq := strings.Cut(strings.TrimPrefix(a, "--"), "=")
		if !allowed[name] {
			rest = append(rest, a)
			continue
		}
		if hasEq {
			vals[name] = val
		} else {
			if i+1 >= len(args) {
				return nil, nil, newCLIError("invalid_params", fmt.Sprintf("flag --%s requires a value", name), ExitUsage, contracts.ErrInvalidParams)
			}
			i++
			vals[name] = args[i]
		}
	}
	return vals, rest, nil
}

func parseCommonParams(args []string, stdin io.Reader, extra map[string]any) (json.RawMessage, error) {
	var (
		paramsRaw  string
		paramsFile string
	)
	for i := 0; i < len(args); i++ {
		a := args[i]
		name, val, hasEq := strings.Cut(a, "=")
		switch name {
		case "--params":
			if hasEq {
				paramsRaw = val
			} else if i+1 < len(args) {
				i++
				paramsRaw = args[i]
			} else {
				return nil, newCLIError("invalid_params", "--params requires a value", ExitUsage, contracts.ErrInvalidParams)
			}
		case "--params-file":
			if hasEq {
				paramsFile = val
			} else if i+1 < len(args) {
				i++
				paramsFile = args[i]
			} else {
				return nil, newCLIError("invalid_params", "--params-file requires a value", ExitUsage, contracts.ErrInvalidParams)
			}
		case "--":
			// ignore
		default:
			if strings.HasPrefix(a, "--") {
				return nil, newCLIError("invalid_params", fmt.Sprintf("unknown flag %q", a), ExitUsage, contracts.ErrInvalidParams)
			}
			return nil, newCLIError("invalid_params", fmt.Sprintf("unexpected positional argument %q", a), ExitUsage, contracts.ErrInvalidParams)
		}
	}

	var base []byte
	switch {
	case paramsRaw == "-":
		var err error
		base, err = io.ReadAll(io.LimitReader(stdin, contracts.MaxLocalRuntimeRPCBytes))
		if err != nil {
			return nil, newCLIError("invalid_params", fmt.Sprintf("read stdin params: %v", err), ExitUsage, err)
		}
	case paramsRaw != "":
		base = []byte(paramsRaw)
	case paramsFile != "":
		var err error
		base, err = os.ReadFile(paramsFile)
		if err != nil {
			return nil, newCLIError("invalid_params", fmt.Sprintf("read params file %q: %v", paramsFile, err), ExitUsage, err)
		}
	}

	if len(base) > 0 {
		if !json.Valid(base) {
			return nil, newCLIError("invalid_params", "params must be valid JSON", ExitUsage, contracts.ErrInvalidParams)
		}
		if len(extra) == 0 {
			return json.RawMessage(base), nil
		}
		var merged map[string]any
		if err := json.Unmarshal(base, &merged); err != nil {
			return nil, newCLIError("invalid_params", "params must be a JSON object when combined with flags", ExitUsage, err)
		}
		for k, v := range extra {
			if _, exists := merged[k]; !exists {
				merged[k] = v
			}
		}
		enc, err := json.Marshal(merged)
		return enc, err
	}
	if len(extra) > 0 {
		enc, err := json.Marshal(extra)
		return enc, err
	}
	return nil, nil
}

func validateProfileName(v string) error {
	if v == "" || v == "." || strings.Contains(v, "..") || strings.ContainsAny(v, "/\\\x00") {
		return newCLIError(
			"invalid_params",
			fmt.Sprintf("invalid --profile %q: path traversal is not allowed", v),
			ExitUsage,
			contracts.ErrInvalidParams,
		)
	}
	return nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func runTerminalAttach(args []string, cfg ClientConfig, out OutputWriter) int {
	m, rem, err := extractFlags(args, []string{"id", "session-id", "incarnation-id", "after-seq", "poll-ms"})
	if err != nil {
		return out.WriteError(err)
	}
	if len(rem) > 0 {
		return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("unexpected argument %q", rem[0]), ExitUsage, contracts.ErrInvalidParams))
	}
	sid := firstNonEmpty(m["session-id"], m["id"])
	if sid == "" {
		return out.WriteError(newCLIError("invalid_params", "terminal attach requires --id <sessionId>", ExitUsage, contracts.ErrInvalidParams))
	}
	var (
		incID    uint64
		afterSeq uint64
		pollDur  = 50 * time.Millisecond
	)
	if v := m["incarnation-id"]; v != "" {
		n, pErr := strconv.ParseUint(v, 10, 64)
		if pErr != nil {
			return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --incarnation-id %q: %v", v, pErr), ExitUsage, contracts.ErrInvalidParams))
		}
		incID = n
	}
	if v := m["after-seq"]; v != "" {
		n, pErr := strconv.ParseUint(v, 10, 64)
		if pErr != nil {
			return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --after-seq %q: %v", v, pErr), ExitUsage, contracts.ErrInvalidParams))
		}
		afterSeq = n
	}
	if v := m["poll-ms"]; v != "" {
		n, pErr := strconv.Atoi(v)
		if pErr != nil || n <= 0 {
			return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --poll-ms %q: expected positive int", v), ExitUsage, contracts.ErrInvalidParams))
		}
		pollDur = time.Duration(n) * time.Millisecond
	}

	client := NewClient(cfg)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	for {
		if ctx.Err() != nil {
			return ExitOK
		}
		req := map[string]any{
			"sessionId": sid,
			"id":        sid,
			"afterSeq":  afterSeq,
			"wait":      false,
		}
		if incID > 0 {
			req["incarnationId"] = incID
		}
		res, err := client.Call(ctx, "terminal.read", req)
		if err != nil {
			if ctx.Err() != nil || strings.Contains(err.Error(), io.EOF.Error()) {
				return ExitOK
			}
			return out.WriteError(err)
		}
		var frame struct {
			Seq           uint64 `json:"seq"`
			IncarnationID uint64 `json:"incarnationId"`
			Data          string `json:"data"`
			Resync        bool   `json:"resync"`
			Exited        bool   `json:"exited"`
			ExitCode      int    `json:"exitCode"`
		}
		if err := json.Unmarshal(res, &frame); err != nil {
			return out.WriteError(newCLIError("invalid_response", fmt.Sprintf("decode terminal.read frame: %v", err), ExitError, err))
		}
		if incID == 0 && frame.IncarnationID > 0 {
			incID = frame.IncarnationID
		}
		if frame.Data != "" {
			if out.JSON {
				_, _ = fmt.Fprintf(out.Stdout, "%s\n", res)
			} else {
				_, _ = io.WriteString(out.Stdout, frame.Data)
			}
		} else if out.JSON && (frame.Resync || frame.Exited) {
			_, _ = fmt.Fprintf(out.Stdout, "%s\n", res)
		}
		if frame.Seq > afterSeq {
			afterSeq = frame.Seq
		}
		if frame.Exited {
			return ExitOK
		}
		if frame.Data == "" && !frame.Resync {
			timer := time.NewTimer(pollDur)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ExitOK
			case <-timer.C:
			}
		}
	}
}

func runServe(args []string, baseCfg ClientConfig, out OutputWriter) int {
	if len(args) > 0 && args[0] == "reset-identity" {
		dataRoot := baseCfg.DataRoot
		for i := 1; i < len(args); i++ {
			if (args[i] == "--data-root" || args[i] == "--data-dir") && i+1 < len(args) {
				i++
				dataRoot = args[i]
			}
		}
		latchPath := filepath.Join(dataRoot, "e2ee-v2-latch.json")
		if err := os.Remove(latchPath); err != nil && !os.IsNotExist(err) {
			return out.WriteError(err)
		}
		_ = rpc.ClearRuntimeMetadata(dataRoot)
		if err := out.WriteResult(map[string]any{
			"ok":       true,
			"dataRoot": dataRoot,
			"reset":    "identity",
		}); err != nil {
			return out.WriteError(err)
		}
		return ExitOK
	}
	if len(args) > 0 {
		switch args[0] {
		case "status":
			args = append([]string{"--status"}, args[1:]...)
		case "stop":
			args = append([]string{"--stop"}, args[1:]...)
		}
	}

	fs := flag.NewFlagSet("orca serve", flag.ContinueOnError)
	fs.SetOutput(out.Stderr)

	cfg := appdaemon.DefaultConfig(baseCfg.DataRoot)
	var (
		dataRoot   string
		dataDir    string
		port       int
		wsPort     int
		foreground bool
		supervise  bool
		doStop     bool
		doStatus   bool
		receiptID  string
	)
	fs.StringVar(&dataRoot, "data-root", cfg.DataRoot, "profile data directory")
	fs.StringVar(&dataDir, "data-dir", "", "alias for --data-root")
	fs.StringVar(&cfg.SocketPath, "socket", baseCfg.SocketPath, "override Unix NDJSON RPC socket path")
	fs.IntVar(&port, "port", 0, "WebSocket + E2EE v2 listener port (default 6768, or 6800 with --managed)")
	fs.IntVar(&wsPort, "ws-port", 0, "alias for --port")
	fs.StringVar(&cfg.BindHost, "bind", cfg.BindHost, "bind host for WebSocket listener")
	fs.BoolVar(&cfg.AllowPublic, "allow-public", false, "allow binding WebSocket listener to a non-loopback address")
	fs.BoolVar(&cfg.RefusePublic, "refuse-public", false, "refuse non-loopback bind even if --allow-public is set")
	fs.BoolVar(&cfg.NoPairing, "no-pairing", false, "disable remote pairing authentication on WebSocket listener")
	fs.StringVar(&cfg.WebRoot, "web-root", "", "static web-client asset directory")
	fs.BoolVar(&cfg.Managed, "managed", false, "run as managed orcad instance")
	fs.BoolVar(&cfg.DisableWS, "disable-ws", false, "disable WebSocket listener (Unix socket only)")
	fs.BoolVar(&cfg.DisableRelay, "disable-relay", false, "disable outbound cloud relay connections")
	fs.StringVar(&cfg.RelayBaseURL, "relay-url", "", "cloud relay base URL")
	fs.StringVar(&cfg.RelayHostID, "relay-host-id", "", "pinned relay host ID")
	fs.BoolVar(&cfg.UseMemoryKeyring, "memory-keyring", false, "use in-memory keyring (headless/CI only)")
	fs.BoolVar(&foreground, "foreground", true, "run daemon in the foreground")
	fs.BoolVar(&supervise, "supervise", false, "supervise daemon with automatic restart/backoff")
	fs.BoolVar(&doStop, "stop", false, "send managed stop request to running daemon")
	fs.BoolVar(&doStatus, "status", false, "query running daemon status")
	fs.StringVar(&receiptID, "receipt-id", "", "stop receipt ID for --stop")

	if err := fs.Parse(args); err != nil {
		return out.WriteError(newCLIError("invalid_params", err.Error(), ExitUsage, contracts.ErrInvalidParams))
	}
	if dataDir != "" {
		cfg.DataRoot = dataDir
	} else {
		cfg.DataRoot = dataRoot
	}
	if wsPort != 0 {
		cfg.WSPort = wsPort
	} else {
		cfg.WSPort = port
	}

	_ = foreground

	if doStatus {
		clientCfg := baseCfg
		clientCfg.DataRoot = cfg.DataRoot
		if cfg.SocketPath != "" {
			clientCfg.SocketPath = cfg.SocketPath
		}
		client := NewClient(clientCfg)
		res, err := client.Call(context.Background(), "status.get", map[string]any{"probe": true})
		if err != nil {
			return out.WriteError(err)
		}
		if err := out.WriteResult(res); err != nil {
			return out.WriteError(err)
		}
		return ExitOK
	}

	if doStop {
		clientCfg := baseCfg
		clientCfg.DataRoot = cfg.DataRoot
		if cfg.SocketPath != "" {
			clientCfg.SocketPath = cfg.SocketPath
		}
		if receiptID == "" {
			receiptID = fmt.Sprintf("cli-stop-%d", time.Now().UnixNano())
		}
		client := NewClient(clientCfg)
		res, err := client.Call(context.Background(), "managedServer.stop", map[string]any{"receiptId": receiptID})
		if err != nil {
			return out.WriteError(err)
		}
		if err := out.WriteResult(res); err != nil {
			return out.WriteError(err)
		}
		return ExitOK
	}

	if err := cfg.Validate(); err != nil {
		return out.WriteError(newCLIError("invalid_config", err.Error(), ExitUsage, err))
	}

	sigCtx, stopSig := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSig()

	backoff := 500 * time.Millisecond
	const maxBackoff = 15 * time.Second
	for {
		d, err := appdaemon.New(cfg)
		if err != nil {
			return out.WriteError(newCLIError("invalid_config", err.Error(), ExitUsage, err))
		}
		startCtx, cancelStart := context.WithTimeout(sigCtx, 30*time.Second)
		err = d.Start(startCtx)
		cancelStart()
		if err != nil {
			exitCode := ExitError
			if appdaemon.IsLockContentionError(err) {
				exitCode = ExitLockContention
			}
			if !supervise || appdaemon.IsLockContentionError(err) || sigCtx.Err() != nil {
				return out.WriteError(newCLIError("startup_failed", err.Error(), exitCode, err))
			}
			select {
			case <-time.After(backoff):
				backoff = min(backoff*2, maxBackoff)
				continue
			case <-sigCtx.Done():
				return ExitOK
			}
		}

		backoff = 500 * time.Millisecond
		_ = out.WriteResult(d.Health())

		<-sigCtx.Done()
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 15*time.Second)
		_ = d.Stop(stopCtx)
		cancelStop()
		return ExitOK
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "orca - pure-Go CLI for the Orca Protocol v3 runtime")
	fmt.Fprintln(w, "\nUsage:")
	fmt.Fprintln(w, "  orca [global flags] <command> [subcommand] [flags]")
	fmt.Fprintln(w, "\nGlobal Flags:")
	for _, f := range GlobalFlags() {
		fmt.Fprintf(w, "  %-18s %s\n", f.Name, f.Description)
	}
	fmt.Fprintln(w, "\nCommand Groups:")
	for _, g := range Registry() {
		fmt.Fprintf(w, "  %-22s %s\n", g.Name, g.Description)
	}
	fmt.Fprintf(w, "  %-22s %s\n", "places", "Browse and manage Places hierarchy (Global -> Projects -> Worktrees -> Sessions)")
	fmt.Fprintf(w, "  %-22s %s\n", "things", "Manage Things, local overrides, and per-place disable switches")
	fmt.Fprintf(w, "  %-22s %s\n", "roles", "Manage Roles and evaluate capability ticks / agent boundaries")
	fmt.Fprintf(w, "  %-22s %s\n", "widget", "Create, list, update state, or remove live UI widgets in Orca slots (top-right, panel, etc.)")
}
