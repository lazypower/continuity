package remote_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lazypower/continuity/internal/config"
	"github.com/lazypower/continuity/internal/remote"
	"github.com/lazypower/continuity/internal/remote/remotetest"
	"github.com/lazypower/continuity/internal/store"
	"github.com/lazypower/continuity/throughline"
)

const (
	sess1 = "0d9e6f2a-4b7c-4c1e-a8f3-62b5d9e1c047"
	sess2 = "e5a1b7c3-2d4f-4a6e-9b8c-0f1e3d5a7c92"
)

type leaves []store.MemNode

func (l leaves) ListLeaves() ([]store.MemNode, error) { return l, nil }

func leaf(uri, l0, session string) store.MemNode {
	return store.MemNode{URI: uri, NodeType: "leaf", Category: "patterns", L0Abstract: l0, L1Overview: "body " + l0,
		SourceSession: session, UpdatedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()}
}

func registered(url string) remote.Settings {
	return func() config.ThroughlineConfig { return config.ThroughlineConfig{URL: url, Token: remotetest.Token} }
}

func writeTranscript(t *testing.T, projects, project, id, body string) string {
	t.Helper()
	dir := filepath.Join(projects, project)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, id+".jsonl")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReconcilePushesMemoriesAndTranscripts(t *testing.T) {
	fake := remotetest.New(t)
	projects := t.TempDir()
	writeTranscript(t, projects, "-Users-me-code-app", sess1, `{"type":"user"}`+"\n")
	writeTranscript(t, projects, "-Users-me-code-app", "not-a-session", "ignored")

	store := leaves{
		leaf("mem://user/a", "alpha", sess1),
		leaf("mem://user/b", "bravo", "cli"), // not a session id: sent as empty
		leaf("mem://user/bad uri", "skipped", ""),
	}
	s := remote.NewSyncer(store, registered(fake.URL), projects)

	report, err := s.Reconcile(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Memories != 2 || report.Pushed != 2 || report.Skipped != 1 || report.TranscriptsQueued != 1 {
		t.Errorf("report = %+v", report)
	}
	mirror := fake.Mirror()
	if mirror["mem://user/a"].SourceSession != sess1 || mirror["mem://user/b"].SourceSession != "" {
		t.Errorf("mirror = %+v", mirror)
	}
	if b, ok := fake.Transcript(sess1); !ok || string(b) != `{"type":"user"}`+"\n" {
		t.Errorf("transcript not uploaded: %q", b)
	}
	if st := s.Status(); !st.Registered || st.TranscriptsUploaded != 1 || st.LastError != "" {
		t.Errorf("status = %+v", st)
	}

	// Second pass: nothing changed, nothing sent. Then a retraction drops.
	report, _ = s.Reconcile(context.Background(), true)
	if report.Pushed != 0 || report.TranscriptsQueued != 0 {
		t.Errorf("idle reconcile = %+v", report)
	}
	if st := s.Status(); st.TranscriptsUploaded != 1 || st.TranscriptsPending != 0 {
		t.Errorf("after an idle pass, status = %+v; want the upload still counted", st)
	}
	s = remote.NewSyncer(store[1:2], registered(fake.URL), projects)
	report, _ = s.Reconcile(context.Background(), true)
	if report.Dropped != 1 {
		t.Errorf("retraction reconcile = %+v, want 1 dropped", report)
	}
}

func TestReconcileNeverOffersOversizedTranscripts(t *testing.T) {
	fake := remotetest.New(t)
	projects := t.TempDir()
	path := writeTranscript(t, projects, "-Users-me-code-app", sess1, "")
	// Sparse: the size is what matters, not the bytes on disk.
	if err := os.Truncate(path, throughline.MaxTranscriptBytes+1); err != nil {
		t.Fatal(err)
	}
	s := remote.NewSyncer(leaves{}, registered(fake.URL), projects)
	report, err := s.Reconcile(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	if report.TranscriptsQueued != 0 {
		t.Errorf("an oversized transcript was offered: %+v", report)
	}
	if st := s.Status(); st.TranscriptsUploaded != 0 || st.TranscriptsPending != 0 {
		t.Errorf("status = %+v", st)
	}
}

func TestReconcileWithoutRegistrationMakesNoCall(t *testing.T) {
	fake := remotetest.New(t)
	s := remote.NewSyncer(leaves{leaf("mem://user/a", "alpha", "")}, func() config.ThroughlineConfig { return config.ThroughlineConfig{} }, t.TempDir())
	if _, err := s.Reconcile(context.Background(), true); err == nil {
		t.Error("unregistered reconcile succeeded")
	}
	if s.Client() != nil {
		t.Error("unregistered syncer returned a client")
	}
	for _, path := range []string{throughline.PathManifest, throughline.PathTranscriptManifest} {
		if n := fake.CallCount(path); n != 0 {
			t.Errorf("%d calls to %s while unregistered", n, path)
		}
	}
}

func TestReconcileUnauthorized(t *testing.T) {
	fake := remotetest.New(t)
	s := remote.NewSyncer(leaves{}, func() config.ThroughlineConfig {
		return config.ThroughlineConfig{URL: fake.URL, Token: "tlh_revoked"}
	}, t.TempDir())
	if _, err := s.Reconcile(context.Background(), true); !errors.Is(err, remote.ErrUnauthorized) {
		t.Errorf("err = %v, want ErrUnauthorized", err)
	}
	if !strings.Contains(s.Status().LastError, "rejected") {
		t.Errorf("status = %+v", s.Status())
	}
}

func TestReconcileBatchesLargeMirrors(t *testing.T) {
	fake := remotetest.New(t)
	big := strings.Repeat("x", 39000)
	var many leaves
	for i := range 300 {
		n := leaf("mem://user/m"+string(rune('a'+i%26))+strings.Repeat("z", i/26), "memory", "")
		n.L2Content = big
		many = append(many, n)
	}
	s := remote.NewSyncer(many, registered(fake.URL), t.TempDir())
	report, err := s.Reconcile(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if report.Pushed != 300 || fake.CallCount(throughline.PathMemories) < 2 {
		t.Errorf("pushed %d in %d batches; want 300 in several", report.Pushed, fake.CallCount(throughline.PathMemories))
	}
}

func TestResolveTranscript(t *testing.T) {
	fake := remotetest.New(t)
	client := remote.New(fake.URL, remotetest.Token)
	projects := t.TempDir()
	cache := filepath.Join(t.TempDir(), "cache")
	ctx := context.Background()

	local := writeTranscript(t, projects, "proj", sess1, "local copy")
	if got, err := remote.ResolveTranscript(ctx, client, projects, cache, sess1); err != nil || got != local {
		t.Errorf("local transcript = %q, %v; want %q", got, err, local)
	}

	fake.PutTranscript(sess2, []byte("remote copy"))
	got, err := remote.ResolveTranscript(ctx, client, projects, cache, sess2)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(got); string(b) != "remote copy" || filepath.Dir(got) != cache {
		t.Errorf("downloaded %q to %s", b, got)
	}
	for path, want := range map[string]os.FileMode{cache: 0o700, got: 0o600} {
		if info, _ := os.Stat(path); info.Mode().Perm() != want {
			t.Errorf("%s mode = %04o, want %04o", path, info.Mode().Perm(), want)
		}
	}

	// A cached copy answers without throughline.
	if again, err := remote.ResolveTranscript(ctx, nil, projects, cache, sess2); err != nil || again != got {
		t.Errorf("cached lookup = %q, %v", again, err)
	}

	for _, bad := range []string{"../../etc/passwd", strings.ToUpper(sess1), ""} {
		if _, err := remote.ResolveTranscript(ctx, client, projects, cache, bad); err == nil {
			t.Errorf("ResolveTranscript(%q) accepted", bad)
		}
	}
}

func TestSearchSectionHeader(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	ok := remote.SearchSection{
		Status: "ok",
		Hosts: []throughline.Host{
			{Hostname: "workstation", LastSeen: now.Add(-2 * time.Hour)},
			{Hostname: "laptop", LastSeen: now.Add(-3 * 24 * time.Hour)},
		},
		Results: make([]remote.SearchHit, 3),
	}
	if got, want := ok.Header(now), "3 remote results from workstation (seen 2h ago), laptop (seen 3d ago); other hosts' views, read-only"; got != want {
		t.Errorf("header = %q\nwant %q", got, want)
	}
	hit := remote.SearchHit{Score: 0.512, Hostname: "workstation", LastSeen: now.Add(-2 * time.Hour), URI: "mem://@workstation/agent/cases/x"}
	if got, want := hit.Line(now), "[0.512] workstation (seen 2h ago) mem://@workstation/agent/cases/x"; got != want {
		t.Errorf("line = %q\nwant %q", got, want)
	}
	for status, want := range map[string]string{"unreachable": "throughline unreachable", "unauthorized": "rejected this host's token"} {
		if got := (remote.SearchSection{Status: status}).Header(now); !strings.Contains(got, want) || !strings.Contains(got, "not searched") {
			t.Errorf("%s header = %q", status, got)
		}
	}
}
