package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lazypower/continuity/internal/config"
	"github.com/lazypower/continuity/internal/engine"
	"github.com/lazypower/continuity/internal/remote"
	"github.com/lazypower/continuity/internal/remote/remotetest"
	"github.com/lazypower/continuity/internal/store"
	"github.com/lazypower/continuity/throughline"
)

const remoteSession = "0d9e6f2a-4b7c-4c1e-a8f3-62b5d9e1c047"

// throughlineServer returns a server with a searchable local memory, wired
// to settings. projects and cache are temp dirs.
func throughlineServer(t *testing.T, settings remote.Settings) *Server {
	t.Helper()
	db, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	eng := engine.New(db, nil)
	emb, _ := engine.NewHashEmbedder(0)
	eng.SetEmbedder(emb)
	node := &store.MemNode{URI: "mem://user/preferences/devbox", NodeType: "leaf", Category: "preferences",
		L0Abstract: "devbox pins every toolchain", L1Overview: "local body"}
	if err := db.UpsertNode(node); err != nil {
		t.Fatal(err)
	}
	stored, _ := db.GetNodeByURI(node.URI)
	if err := eng.EmbedNode(t.Context(), stored); err != nil {
		t.Fatal(err)
	}
	srv := New(db, eng, "test-version")
	srv.SetThroughline(remote.NewSyncer(db, settings, t.TempDir()), t.TempDir(), filepath.Join(t.TempDir(), "cache"))
	return srv
}

func unregistered() config.ThroughlineConfig { return config.ThroughlineConfig{} }

func registeredAt(u string) remote.Settings {
	return func() config.ThroughlineConfig { return config.ThroughlineConfig{URL: u, Token: remotetest.Token} }
}

func getJSON(t *testing.T, srv *Server, path string) (int, map[string]json.RawMessage) {
	t.Helper()
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, newTestRequest("GET", path, nil))
	var out map[string]json.RawMessage
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

func searchRemoteSection(t *testing.T, srv *Server, query string) (*remote.SearchSection, int) {
	t.Helper()
	code, out := getJSON(t, srv, "/api/search?q="+url.QueryEscape(query))
	if code != http.StatusOK {
		t.Fatalf("search = %d: %s", code, out["error"])
	}
	var local []json.RawMessage
	_ = json.Unmarshal(out["results"], &local)
	raw, ok := out["remote"]
	if !ok {
		return nil, len(local)
	}
	var sec remote.SearchSection
	if err := json.Unmarshal(raw, &sec); err != nil {
		t.Fatal(err)
	}
	return &sec, len(local)
}

func TestSearchUnregisteredHasNoRemoteSection(t *testing.T) {
	srv := throughlineServer(t, unregistered)
	sec, local := searchRemoteSection(t, srv, "devbox toolchain")
	if sec != nil {
		t.Errorf("unregistered search has a remote section: %+v", sec)
	}
	if local != 1 {
		t.Errorf("local results = %d, want 1", local)
	}
}

func TestSearchMergesRemoteHits(t *testing.T) {
	fake := remotetest.New(t)
	seen := time.Now().Add(-2 * time.Hour).UTC().Truncate(time.Second)
	fake.Search = throughline.SearchResponse{
		Hosts: []throughline.Host{{Hostname: "workstation", LastSeen: seen}},
		Hits: []throughline.Hit{{HostID: "3f2b8c1e-9a4d-4e6f-8b21-7c5d0e9f1a23", Hostname: "workstation", LastSeen: seen,
			URI: "mem://@workstation/user/preferences/devbox", Category: "preferences", L0: "their devbox note", Score: 0.4,
			SourceSession: remoteSession}},
	}
	srv := throughlineServer(t, registeredAt(fake.URL))

	sec, local := searchRemoteSection(t, srv, "devbox toolchain")
	if local != 1 || sec == nil || sec.Status != "ok" || len(sec.Results) != 1 || len(sec.Hosts) != 1 {
		t.Fatalf("local %d, remote %+v", local, sec)
	}
	if sec.Results[0].URI != "mem://@workstation/user/preferences/devbox" || sec.Results[0].L0Abstract != "their devbox note" {
		t.Errorf("remote hit = %+v", sec.Results[0])
	}

	code, out := getJSON(t, srv, "/api/search?q=devbox&local_only=true")
	if _, ok := out["remote"]; code != http.StatusOK || ok {
		t.Errorf("local_only search still asked throughline")
	}
}

func TestSearchReportsUnreachableAndUnauthorized(t *testing.T) {
	fake := remotetest.New(t)
	fake.Delay = 2 * time.Second
	srv := throughlineServer(t, registeredAt(fake.URL))
	start := time.Now()
	sec, local := searchRemoteSection(t, srv, "devbox")
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		t.Errorf("search waited %v for a stalled throughline", elapsed)
	}
	if sec == nil || sec.Status != "unreachable" || local != 1 {
		t.Errorf("stalled throughline: local %d, remote %+v", local, sec)
	}

	down := throughlineServer(t, func() config.ThroughlineConfig {
		return config.ThroughlineConfig{URL: "http://127.0.0.1:1", Token: remotetest.Token}
	})
	if sec, _ := searchRemoteSection(t, down, "devbox"); sec == nil || sec.Status != "unreachable" {
		t.Errorf("closed port: %+v", sec)
	}

	fake2 := remotetest.New(t)
	revoked := throughlineServer(t, func() config.ThroughlineConfig {
		return config.ThroughlineConfig{URL: fake2.URL, Token: "tlh_revoked"}
	})
	if sec, _ := searchRemoteSection(t, revoked, "devbox"); sec == nil || sec.Status != "unauthorized" {
		t.Errorf("revoked token: %+v", sec)
	}
}

func TestShowRemoteMemory(t *testing.T) {
	fake := remotetest.New(t)
	uri := "mem://@workstation/user/preferences/devbox"
	fake.Shown[uri] = throughline.RemoteMemory{
		Host:   throughline.Host{Hostname: "workstation", LastSeen: time.Now()},
		HostID: "3f2b8c1e-9a4d-4e6f-8b21-7c5d0e9f1a23",
		Memory: throughline.Memory{URI: uri, Category: "preferences", L0: "their note", L1: "their body", SourceSession: remoteSession},
	}
	srv := throughlineServer(t, registeredAt(fake.URL))

	code, out := getJSON(t, srv, "/api/memories?uri="+url.QueryEscape(uri))
	if code != http.StatusOK || string(out["body"]) != `"their body"` || string(out["remote"]) != "true" || string(out["hostname"]) != `"workstation"` {
		t.Errorf("show remote = %d %v", code, out)
	}
	if code, _ := getJSON(t, srv, "/api/memories?uri="+url.QueryEscape("mem://@workstation/user/missing")); code != http.StatusNotFound {
		t.Errorf("missing remote memory = %d, want 404", code)
	}

	fake.PutTranscript(remoteSession, []byte("remote transcript\n"))
	code, out = getJSON(t, srv, "/api/memories/transcript?uri="+url.QueryEscape(uri))
	var path string
	_ = json.Unmarshal(out["path"], &path)
	if b, _ := os.ReadFile(path); code != http.StatusOK || string(b) != "remote transcript\n" {
		t.Errorf("transcript = %d %q at %q", code, b, path)
	}

	unreg := throughlineServer(t, unregistered)
	if code, _ := getJSON(t, unreg, "/api/memories?uri="+url.QueryEscape(uri)); code != http.StatusNotFound {
		t.Errorf("remote show while unregistered = %d, want 404", code)
	}
}

func TestTranscriptForLocalMemoryWithoutSession(t *testing.T) {
	srv := throughlineServer(t, unregistered)
	code, out := getJSON(t, srv, "/api/memories/transcript?uri="+url.QueryEscape("mem://user/preferences/devbox"))
	if code != http.StatusNotFound || !strings.Contains(string(out["error"]), "names no session") {
		t.Errorf("transcript without session = %d %s", code, out["error"])
	}
}

func TestOrientationBlockOnlyWhenRegistered(t *testing.T) {
	fake := remotetest.New(t)
	reg := throughlineServer(t, registeredAt(fake.URL)).renderContext("", "", true)
	if !strings.Contains(reg, remote.Orientation) {
		t.Error("registered context lacks the orientation block")
	}
	if n := fake.CallCount(throughline.PathSearch) + fake.CallCount(throughline.PathHosts); n != 0 {
		t.Errorf("SessionStart made %d calls to throughline", n)
	}
	unreg := throughlineServer(t, unregistered).renderContext("", "", true)
	if strings.Contains(unreg, "Throughline") {
		t.Error("unregistered context mentions throughline")
	}
}

func TestThroughlineStatus(t *testing.T) {
	fake := remotetest.New(t)
	fake.Hosts = []throughline.Host{{Hostname: "elsewhere", LastSeen: time.Now()}}
	srv := throughlineServer(t, registeredAt(fake.URL))
	code, out := getJSON(t, srv, "/api/throughline")
	if code != http.StatusOK || string(out["registered"]) != "true" || !strings.Contains(string(out["hosts"]), "elsewhere") {
		t.Errorf("status = %d %v", code, out)
	}
	code, out = getJSON(t, throughlineServer(t, unregistered), "/api/throughline")
	if code != http.StatusOK || string(out["registered"]) != "false" {
		t.Errorf("unregistered status = %d %v", code, out)
	}
}
