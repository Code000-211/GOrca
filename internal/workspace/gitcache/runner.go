package gitcache

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// GitRunner executes read-only git inspection commands for a worktree.
// Implementations must avoid mutating the index (e.g. GIT_OPTIONAL_LOCKS=0).
type GitRunner interface {
	Status(ctx context.Context, worktreePath string) (string, error)
	Diff(ctx context.Context, worktreePath string) (string, error)
	Branch(ctx context.Context, worktreePath string) (string, error)
}

// ExecGitRunner executes real `git` subprocesses behind GitRunner.
type ExecGitRunner struct {
	// GitBinary overrides the git executable path (defaults to "git").
	GitBinary string
}

// NewExecGitRunner returns an ExecGitRunner using the system git binary.
func NewExecGitRunner() *ExecGitRunner {
	return &ExecGitRunner{GitBinary: "git"}
}

func (r *ExecGitRunner) gitBinary() string {
	if r != nil && strings.TrimSpace(r.GitBinary) != "" {
		return r.GitBinary
	}
	return "git"
}

// Status runs `git status --porcelain=v1 -b`.
func (r *ExecGitRunner) Status(ctx context.Context, worktreePath string) (string, error) {
	return r.run(ctx, worktreePath, "status", "--porcelain=v1", "-b")
}

// Diff runs `git diff`.
func (r *ExecGitRunner) Diff(ctx context.Context, worktreePath string) (string, error) {
	return r.run(ctx, worktreePath, "diff")
}

// Branch runs `git branch --show-current`.
func (r *ExecGitRunner) Branch(ctx context.Context, worktreePath string) (string, error) {
	out, err := r.run(ctx, worktreePath, "branch", "--show-current")
	return strings.TrimSpace(out), err
}

func (r *ExecGitRunner) run(ctx context.Context, worktreePath string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, r.gitBinary(), args...)
	cmd.Dir = worktreePath
	cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0", "LC_ALL=C")

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return "", fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return stdout.String(), nil
}
