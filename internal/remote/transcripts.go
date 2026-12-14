package remote

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/lazypower/continuity/throughline"
)

// ClaudeProjectsDir is where Claude Code writes session transcripts:
// $CLAUDE_CONFIG_DIR/projects, or ~/.claude/projects.
func ClaudeProjectsDir() (string, error) {
	if dir := os.Getenv("CLAUDE_CONFIG_DIR"); dir != "" {
		return filepath.Join(dir, "projects"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".claude", "projects"), nil
}

// Transcripts lists every transcript under projectsDir named by a valid
// session id, with its size. It is the one authority on which transcripts
// this host holds; reconcile lists with it and FindTranscript looks up with
// the same layout, <projectsDir>/<project>/<session_id>.jsonl.
func Transcripts(projectsDir string) (throughline.TranscriptManifest, map[string]string, error) {
	matches, err := filepath.Glob(filepath.Join(projectsDir, "*", "*.jsonl"))
	if err != nil {
		return nil, nil, err
	}
	sizes := throughline.TranscriptManifest{}
	paths := map[string]string{}
	for _, path := range matches {
		id := strings.TrimSuffix(filepath.Base(path), ".jsonl")
		if !throughline.ValidSessionID(id) {
			continue
		}
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		// One session id should live in one project; keep the larger copy if not.
		if prev, ok := sizes[id]; ok && prev >= info.Size() {
			continue
		}
		sizes[id] = info.Size()
		paths[id] = path
	}
	return sizes, paths, nil
}

// FindTranscript returns the local path of sessionID's transcript, or "" if
// this host does not have it.
func FindTranscript(projectsDir, sessionID string) string {
	if !throughline.ValidSessionID(sessionID) {
		return ""
	}
	matches, _ := filepath.Glob(filepath.Join(projectsDir, "*", sessionID+".jsonl"))
	var best string
	var bestSize int64 = -1
	for _, path := range matches {
		if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() && info.Size() > bestSize {
			best, bestSize = path, info.Size()
		}
	}
	return best
}

// TranscriptCacheDir is where throughline's copies land:
// ~/.cache/continuity/transcripts.
func TranscriptCacheDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".cache", "continuity", "transcripts"), nil
}

// ResolveTranscript returns a local path for sessionID's transcript: this
// host's own copy if it has one, then an earlier download in cacheDir, then
// throughline's copy downloaded into cacheDir (0700, files 0600). A download
// that outlives its caller still lands in the cache, so a retry finds it.
// client may be nil when not registered.
func ResolveTranscript(ctx context.Context, client *Client, projectsDir, cacheDir, sessionID string) (string, error) {
	if !throughline.ValidSessionID(sessionID) {
		return "", fmt.Errorf("invalid session id %q", sessionID)
	}
	if path := FindTranscript(projectsDir, sessionID); path != "" {
		return path, nil
	}
	dest := filepath.Join(cacheDir, sessionID+".jsonl")
	if info, err := os.Stat(dest); err == nil && info.Mode().IsRegular() {
		return dest, nil
	}
	if client == nil {
		return "", fmt.Errorf("transcript %s is not on this host and throughline is not configured", sessionID)
	}

	if err := os.MkdirAll(cacheDir, 0o700); err != nil {
		return "", fmt.Errorf("create transcript cache: %w", err)
	}
	if err := os.Chmod(cacheDir, 0o700); err != nil {
		return "", fmt.Errorf("chmod transcript cache: %w", err)
	}
	tmp, err := os.CreateTemp(cacheDir, ".fetch-*")
	if err != nil {
		return "", fmt.Errorf("create cache file: %w", err)
	}
	defer os.Remove(tmp.Name())
	if err := client.GetTranscript(ctx, sessionID, tmp); err != nil {
		tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmp.Name(), dest); err != nil {
		return "", fmt.Errorf("store cached transcript: %w", err)
	}
	return dest, nil
}
