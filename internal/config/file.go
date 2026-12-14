package config

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Path returns the default config file path: ~/.continuity/config.toml.
// Mirrors store.DefaultDBPath's shape for the sibling file in the same
// directory.
func Path() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".continuity", "config.toml"), nil
}

// Load reads config.toml from the default path and overlays it onto
// Default(). A missing file is not an error — it returns Default() unchanged,
// since config.toml is optional (every field has a working default).
//
// This is intentionally NOT a general TOML parser: continuity has no TOML
// dependency in go.mod and this project's guardrails forbid adding one for a
// single scalar field. LoadFile below reads exactly the subset of TOML this
// project actually writes (a flat `[section]` header followed by `key =
// "value"` or `key = bool` lines, one section deep, string/bool/number
// scalars only) — sufficient for every field Config declares today. If config.toml
// ever needs richer TOML (arrays, nested tables, multi-line strings), that is
// the trigger to reconsider a real TOML library rather than extending this
// further.
func Load() (Config, error) {
	path, err := Path()
	if err != nil {
		return Config{}, err
	}
	return LoadFile(path)
}

// LoadFile is Load with an explicit path, for tests.
func LoadFile(path string) (Config, error) {
	cfg := Default()
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil
		}
		return cfg, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	section := ""
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = strings.TrimSpace(line[1 : len(line)-1])
			continue
		}
		key, val, ok := splitKV(line)
		if !ok {
			continue // ignore anything we don't recognize rather than fail closed on it
		}
		applyKV(&cfg, section, key, val)
	}
	if err := sc.Err(); err != nil {
		return cfg, fmt.Errorf("read %s: %w", path, err)
	}
	return cfg, nil
}

// splitKV splits a "key = value" line, trims whitespace, and strips a single
// layer of surrounding double quotes from string values. ok is false if there
// is no '=' on the line.
func splitKV(line string) (key, val string, ok bool) {
	i := strings.Index(line, "=")
	if i < 0 {
		return "", "", false
	}
	key = strings.TrimSpace(line[:i])
	val = strings.TrimSpace(line[i+1:])
	if len(val) >= 2 && strings.HasPrefix(val, `"`) && strings.HasSuffix(val, `"`) {
		val = val[1 : len(val)-1]
	}
	return key, val, true
}

// applyKV writes one recognized (section, key) into cfg. Unknown
// section/key pairs are silently ignored (forward-compatible with a
// hand-edited config.toml that has stray keys), matching Load's doc comment.
func applyKV(cfg *Config, section, key, val string) {
	switch section {
	case "server":
		switch key {
		case "bind":
			cfg.Server.Bind = val
		case "port":
			if n, err := parseIntStrict(val); err == nil {
				cfg.Server.Port = n
			}
		}
	case "database":
		if key == "path" {
			cfg.Database.Path = val
		}
	case "llm":
		switch key {
		case "provider":
			cfg.LLM.Provider = val
		case "model":
			cfg.LLM.Model = val
		case "ollama_url":
			cfg.LLM.OllamaURL = val
		case "ollama_model":
			cfg.LLM.OllamaModel = val
		case "embedding_model":
			cfg.LLM.EmbeddingModel = val
		case "anthropic_key":
			cfg.LLM.AnthropicKey = val
		}
	case "extraction":
		switch key {
		case "auto":
			cfg.Extraction.Auto = parseBoolLoose(val)
		case "relational_auto":
			cfg.Extraction.RelationalAuto = parseBoolLoose(val)
		}
	case "embedder":
		if key == "backend" {
			cfg.Embedder.Backend = val
		}
	case "throughline":
		switch key {
		case "url":
			cfg.Throughline.URL = val
		case "token":
			cfg.Throughline.Token = val
		}
	}
}

func parseBoolLoose(s string) bool {
	s = strings.ToLower(strings.TrimSpace(s))
	return s == "true" || s == "1" || s == "yes"
}

func parseIntStrict(s string) (int, error) {
	n := 0
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty int")
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0, fmt.Errorf("not an int: %q", s)
		}
		n = n*10 + int(r-'0')
	}
	return n, nil
}

// SetEmbedderBackend writes (or updates in place) the [embedder].backend key
// in the config file at path, preserving every other line verbatim. Used
// exclusively by `continuity embedder use`, the sole migration verb (see
// EmbedderConfig.Backend's doc comment). Creates the file (and [embedder]
// section) if absent.
func SetEmbedderBackend(path, backend string) error {
	return setKeys(path, "embedder", [][2]string{{"backend", backend}})
}

// SetThroughline writes the [throughline] url and token, preserving every
// other line verbatim. The file holds a token afterward, so it is left 0600
// whatever its mode was before.
func SetThroughline(path, url, token string) error {
	return setKeys(path, "throughline", [][2]string{{"url", url}, {"token", token}})
}

// RemoveThroughline deletes the [throughline] section, preserving every other
// line verbatim. A missing file or section is not an error.
func RemoveThroughline(path string) error {
	lines, err := readLines(path)
	if err != nil || lines == nil {
		return err
	}
	out := make([]string, 0, len(lines))
	section := ""
	for _, line := range lines {
		if name, ok := sectionHeader(line); ok {
			section = name
		}
		if section == "throughline" {
			continue
		}
		out = append(out, line)
	}
	for len(out) > 0 && strings.TrimSpace(out[len(out)-1]) == "" {
		out = out[:len(out)-1]
	}
	return writeLines(path, out)
}

// InsecureTokenFile reports whether the config file at path holds a
// throughline token while group or others can read it.
func InsecureTokenFile(path string, cfg Config) bool {
	if cfg.Throughline.Token == "" {
		return false
	}
	info, err := os.Stat(path)
	return err == nil && info.Mode().Perm()&0o077 != 0
}

// setKeys writes each key = "value" into section, updating keys in place and
// appending missing ones at the end of the section (or a new section at the
// end of the file). Every other line is preserved verbatim.
func setKeys(path, target string, kvs [][2]string) error {
	lines, err := readLines(path)
	if err != nil {
		return err
	}
	written := map[string]bool{}
	writeMissing := func(out []string) []string {
		for _, kv := range kvs {
			if !written[kv[0]] {
				out = append(out, fmt.Sprintf("%s = %q", kv[0], kv[1]))
				written[kv[0]] = true
			}
		}
		return out
	}

	out := make([]string, 0, len(lines)+len(kvs)+2)
	section := ""
	sawSection := false
	for _, line := range lines {
		if name, ok := sectionHeader(line); ok {
			// Leaving the target section: add any keys it lacked.
			if section == target {
				out = writeMissing(out)
			}
			section = name
			if section == target {
				sawSection = true
			}
			out = append(out, line)
			continue
		}
		if section == target {
			if key, _, ok := splitKV(strings.TrimSpace(line)); ok {
				replaced := false
				for _, kv := range kvs {
					if kv[0] == key {
						out = append(out, fmt.Sprintf("%s = %q", kv[0], kv[1]))
						written[key] = true
						replaced = true
						break
					}
				}
				if replaced {
					continue
				}
			}
		}
		out = append(out, line)
	}
	if section == target {
		out = writeMissing(out)
	}
	if !sawSection {
		if len(out) > 0 {
			out = append(out, "")
		}
		out = append(out, "["+target+"]")
		out = writeMissing(out)
	}
	return writeLines(path, out)
}

func sectionHeader(line string) (string, bool) {
	trimmed := strings.TrimSpace(line)
	if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
		return strings.TrimSpace(trimmed[1 : len(trimmed)-1]), true
	}
	return "", false
}

// readLines returns the file's lines, or nil for a missing or empty file.
func readLines(path string) ([]string, error) {
	existing, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if len(existing) == 0 {
		return nil, nil
	}
	return strings.Split(strings.TrimRight(string(existing), "\n"), "\n"), nil
}

// writeLines writes the config file 0600, creating its directory 0700. The
// mode is set explicitly because os.WriteFile keeps an existing file's mode.
func writeLines(path string, lines []string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create config dir: %w", err)
	}
	content := strings.Join(lines, "\n") + "\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return fmt.Errorf("chmod %s: %w", path, err)
	}
	return nil
}
