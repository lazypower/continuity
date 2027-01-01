package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lazypower/continuity/internal/config"
)

// unregisterHome points HOME at a temp dir holding a registered config.
func unregisterHome(t *testing.T) (home, cfgPath string) {
	t.Helper()
	home = t.TempDir()
	t.Setenv("HOME", home)
	cfgPath, err := config.Path()
	if err != nil {
		t.Fatalf("config.Path: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(cfgPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := config.SetThroughline(cfgPath, "https://throughline.example.com", "tok"); err != nil {
		t.Fatalf("SetThroughline: %v", err)
	}
	return home, cfgPath
}

func TestUnregisterRemovesTranscriptCache(t *testing.T) {
	home, cfgPath := unregisterHome(t)

	cache := filepath.Join(home, ".cache", "continuity", "transcripts")
	if err := os.MkdirAll(cache, 0o700); err != nil {
		t.Fatal(err)
	}
	cached := filepath.Join(cache, "abc.jsonl")
	if err := os.WriteFile(cached, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	local := filepath.Join(home, ".claude", "projects", "p", "local.jsonl")
	if err := os.MkdirAll(filepath.Dir(local), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(local, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	out, err := captureStdout(t, func() error { return runUnregister(nil, []string{"throughline"}) })
	if err != nil {
		t.Fatalf("runUnregister: %v", err)
	}
	if _, err := os.Stat(cache); !os.IsNotExist(err) {
		t.Errorf("cache dir still present: %v", err)
	}
	if _, err := os.Stat(local); err != nil {
		t.Errorf("local transcript touched: %v", err)
	}
	data, err := os.ReadFile(cfgPath)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "[throughline]") {
		t.Errorf("config still has [throughline]:\n%s", data)
	}
	if !strings.Contains(out, "Removed "+cache+".") {
		t.Errorf("output does not name the cache dir %q:\n%s", cache, out)
	}
}

func TestUnregisterWithoutCache(t *testing.T) {
	home, cfgPath := unregisterHome(t)

	out, err := captureStdout(t, func() error { return runUnregister(nil, []string{"throughline"}) })
	if err != nil {
		t.Fatalf("runUnregister with no cache: %v", err)
	}
	data, _ := os.ReadFile(cfgPath)
	if strings.Contains(string(data), "[throughline]") {
		t.Errorf("config still has [throughline]:\n%s", data)
	}
	if !strings.Contains(out, "Unregistered from throughline") {
		t.Errorf("unexpected output:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(home, ".cache", "continuity", "transcripts")); !os.IsNotExist(err) {
		t.Errorf("cache dir should not exist: %v", err)
	}
}
