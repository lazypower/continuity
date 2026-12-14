package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSetAndRemoveThroughline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	before := "# mine\n[server]\nport = 4000\n\n[embedder]\nbackend = \"model2vec\"\n"
	if err := os.WriteFile(path, []byte(before), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := SetThroughline(path, "http://192.168.1.10:8770", "tlh_one"); err != nil {
		t.Fatal(err)
	}
	if err := SetThroughline(path, "http://192.168.1.10:8770", "tlh_two"); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(path)
	if info.Mode().Perm() != 0o600 {
		t.Errorf("mode = %04o, want 0600 once it holds a token", info.Mode().Perm())
	}
	cfg, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Throughline.Registered() || cfg.Throughline.Token != "tlh_two" || cfg.Server.Port != 4000 || cfg.Embedder.Backend != "model2vec" {
		t.Errorf("loaded %+v", cfg)
	}
	if b, _ := os.ReadFile(path); strings.Count(string(b), "token =") != 1 || !strings.HasPrefix(string(b), "# mine\n") {
		t.Errorf("file after two registers:\n%s", b)
	}

	if err := RemoveThroughline(path); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(path); string(b) != before {
		t.Errorf("after unregister:\n%s\nwant:\n%s", b, before)
	}
	if cfg, _ := LoadFile(path); cfg.Throughline.Registered() {
		t.Error("still registered after RemoveThroughline")
	}
	if err := RemoveThroughline(filepath.Join(t.TempDir(), "absent.toml")); err != nil {
		t.Errorf("RemoveThroughline on a missing file: %v", err)
	}
}

func TestInsecureTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := SetThroughline(path, "http://h:1", "tlh_x"); err != nil {
		t.Fatal(err)
	}
	cfg, _ := LoadFile(path)
	if InsecureTokenFile(path, cfg) {
		t.Error("0600 file reported insecure")
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if !InsecureTokenFile(path, cfg) {
		t.Error("0644 file with a token not reported")
	}
	if InsecureTokenFile(path, Default()) {
		t.Error("file without a token reported")
	}
}
