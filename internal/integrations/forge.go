package integrations

import (
	"context"
	"strings"
	"time"
)

// ForgeKind identifies a supported source-control forge.
type ForgeKind string

const (
	ForgeGitHub      ForgeKind = "github"
	ForgeGitLab      ForgeKind = "gitlab"
	ForgeBitbucket   ForgeKind = "bitbucket"
	ForgeGitea       ForgeKind = "gitea"
	ForgeAzureDevOps ForgeKind = "azure-devops"
)

// RepoRef uniquely identifies a repository on a forge.
type RepoRef struct {
	Host    string
	Owner   string
	Repo    string
	Project string // Used by Azure DevOps (org/project/repo)
	BaseURL string // Optional override for self-hosted instances
}

// Key returns a stable normalized repository identifier.
func (r RepoRef) Key() string {
	host := strings.ToLower(strings.TrimSpace(r.Host))
	if r.Project != "" {
		return host + "/" + r.Owner + "/" + r.Project + "/" + r.Repo
	}
	return host + "/" + r.Owner + "/" + r.Repo
}

// RepoInfo captures normalized repository metadata.
type RepoInfo struct {
	Provider      ForgeKind
	Owner         string
	Name          string
	FullName      string
	DefaultBranch string
	Private       bool
	WebURL        string
	Description   string
}

// PullRequest captures a normalized PR/MR across all forges.
type PullRequest struct {
	Provider      ForgeKind
	Number        int
	Title         string
	Body          string
	State         string // "open", "closed", "merged"
	Draft         bool
	HeadBranch    string
	BaseBranch    string
	Author        string
	WebURL        string
	HeadSHA       string
	Mergeable     *bool
	StackParent   int // Non-zero when linked as part of a PR stack.
	UpdatedAt     time.Time
	CreatedAt     time.Time
}

// CheckRun captures normalized CI/pipeline check status for a PR/MR.
type CheckRun struct {
	Name       string
	Status     string // "queued", "in_progress", "completed"
	Conclusion string // "success", "failure", "cancelled", "skipped", ""
	DetailsURL string
}

// ReviewComment captures a PR/MR review or discussion comment.
type ReviewComment struct {
	ID        string
	Author    string
	Body      string
	Path      string
	Line      int
	WebURL    string
	CreatedAt time.Time
}

// Issue captures a normalized forge issue or work item.
type Issue struct {
	ID        string
	Number    int
	Title     string
	Body      string
	State     string
	Author    string
	Labels    []string
	WebURL    string
	UpdatedAt time.Time
}

// ListPRsOptions configures PR/MR listing and pagination.
type ListPRsOptions struct {
	State      string // "open", "closed", "all"
	HeadBranch string
	BaseBranch string
	Page       int
	PerPage    int
}

// CreatePRInput captures parameters to open a new PR/MR.
type CreatePRInput struct {
	Title       string
	Body        string
	HeadBranch  string
	BaseBranch  string
	Draft       bool
	StackParent int
}

// ForgeProvider is the unified interface implemented by GitHub, GitLab,
// Bitbucket, Gitea, and Azure DevOps adapters.
type ForgeProvider interface {
	Kind() ForgeKind
	SupportsHost(host string) bool
	GetRepo(ctx context.Context, ref RepoRef) (*RepoInfo, error)
	ListPullRequests(ctx context.Context, ref RepoRef, opts ListPRsOptions) ([]PullRequest, error)
	FindPullRequestByBranch(ctx context.Context, ref RepoRef, branch string) (*PullRequest, error)
	CreatePullRequest(ctx context.Context, ref RepoRef, input CreatePRInput) (*PullRequest, error)
	ListCheckRuns(ctx context.Context, ref RepoRef, prNumber int) ([]CheckRun, error)
	ListComments(ctx context.Context, ref RepoRef, prNumber int) ([]ReviewComment, error)
	ListIssues(ctx context.Context, ref RepoRef, state string, page int) ([]Issue, error)
}
