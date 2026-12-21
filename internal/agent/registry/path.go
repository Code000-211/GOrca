package registry

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
)

// StandardUserBinDirs returns common user-level CLI installation directories
// (in priority order) that non-login daemons/systemd services often omit from PATH.
func StandardUserBinDirs(home string) []string {
	var dirs []string
	add := func(d string) {
		if d == "" {
			return
		}
		if fi, err := os.Stat(d); err == nil && fi.IsDir() {
			dirs = append(dirs, d)
		}
	}
	if home != "" {
		add(filepath.Join(home, ".local", "bin"))
		add(filepath.Join(home, "bin"))
		add(filepath.Join(home, ".micropi", "bin"))
		add(filepath.Join(home, ".micropi", "agent", "bin"))
		add(filepath.Join(home, "go", "bin"))
		add(filepath.Join(home, ".cargo", "bin"))
		add(filepath.Join(home, ".bun", "bin"))
		add(filepath.Join(home, ".npm-global", "bin"))
		add(filepath.Join(home, ".npm", "bin"))
		add(filepath.Join(home, ".volta", "bin"))
		add(filepath.Join(home, ".asdf", "shims"))
		add(filepath.Join(home, ".mise", "shims"))
		add(filepath.Join(home, ".local", "share", "mise", "shims"))
		add(filepath.Join(home, ".fnm", "current", "bin"))
		add(filepath.Join(home, ".nodenv", "shims"))
		add(filepath.Join(home, ".pyenv", "shims"))

		// NVM Node installs: pick newest version bins first.
		nvmDir := filepath.Join(home, ".nvm", "versions", "node")
		if entries, err := os.ReadDir(nvmDir); err == nil && len(entries) > 0 {
			names := make([]string, 0, len(entries))
			for _, e := range entries {
				if e.IsDir() {
					names = append(names, e.Name())
				}
			}
			slices.Sort(names)
			for i := len(names) - 1; i >= 0; i-- {
				add(filepath.Join(nvmDir, names[i], "bin"))
			}
		}
	}
	if runtime.GOOS != "windows" {
		add("/opt/homebrew/bin")
		add("/opt/homebrew/sbin")
		add("/usr/local/bin")
		add("/usr/local/go/bin")
		add("/usr/bin")
		add("/bin")
	}
	return dirs
}

// EnrichedPATH returns basePATH augmented with StandardUserBinDirs(home),
// preserving existing order and deduplicating entries.
func EnrichedPATH(basePATH, home string) string {
	sep := string(os.PathListSeparator)
	seen := make(map[string]struct{})
	var out []string
	add := func(dir string) {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			return
		}
		clean := filepath.Clean(dir)
		if _, ok := seen[clean]; ok {
			return
		}
		seen[clean] = struct{}{}
		out = append(out, clean)
	}
	for _, p := range filepath.SplitList(basePATH) {
		add(p)
	}
	for _, d := range StandardUserBinDirs(home) {
		add(d)
	}
	return strings.Join(out, sep)
}

// EnrichEnvPATH returns a copy of env with its PATH entry enriched using
// StandardUserBinDirs(home). If PATH is absent, it is appended.
func EnrichEnvPATH(env []string, home string) []string {
	if home == "" {
		home, _ = os.UserHomeDir()
	}
	out := make([]string, 0, len(env)+1)
	found := false
	for _, kv := range env {
		if strings.HasPrefix(kv, "PATH=") {
			out = append(out, "PATH="+EnrichedPATH(strings.TrimPrefix(kv, "PATH="), home))
			found = true
			continue
		}
		out = append(out, kv)
	}
	if !found {
		out = append(out, "PATH="+EnrichedPATH(os.Getenv("PATH"), home))
	}
	return out
}

// LookPathUser locates executable name on the current PATH first, and if not
// found (and name has no path separator), probes StandardUserBinDirs(os.UserHomeDir()).
// If PATH is explicitly empty (e.g. unit tests isolating with t.Setenv("PATH", "")),
// it respects that explicit empty PATH and does NOT probe host user directories.
func LookPathUser(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", exec.ErrNotFound
	}
	if p, err := exec.LookPath(name); err == nil && p != "" {
		return p, nil
	}
	// Preserve explicit empty-PATH test isolation (e.g. t.Setenv("PATH", "")).
	if rawPath, ok := os.LookupEnv("PATH"); ok && strings.TrimSpace(rawPath) == "" {
		return "", &exec.Error{Name: name, Err: exec.ErrNotFound}
	}
	// If caller passed a path with separator, exec.LookPath already checked it.
	if strings.ContainsRune(name, os.PathSeparator) || (runtime.GOOS == "windows" && strings.ContainsRune(name, '/')) {
		return "", &exec.Error{Name: name, Err: exec.ErrNotFound}
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return "", &exec.Error{Name: name, Err: exec.ErrNotFound}
	}
	for _, dir := range StandardUserBinDirs(home) {
		cand := filepath.Join(dir, name)
		fi, statErr := os.Stat(cand)
		if statErr != nil || fi.IsDir() {
			continue
		}
		if runtime.GOOS == "windows" || fi.Mode().Perm()&0o111 != 0 {
			return cand, nil
		}
	}
	return "", &exec.Error{Name: name, Err: exec.ErrNotFound}
}

// LookPathUserAny returns the first binary found among candidates via LookPathUser.
func LookPathUserAny(names ...string) (string, string, error) {
	for _, name := range names {
		if p, err := LookPathUser(name); err == nil && p != "" {
			return name, p, nil
		}
	}
	first := ""
	if len(names) > 0 {
		first = names[0]
	}
	return "", "", &exec.Error{Name: first, Err: exec.ErrNotFound}
}
