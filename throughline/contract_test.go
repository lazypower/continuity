package throughline_test

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lazypower/continuity/throughline"
	"github.com/lazypower/continuity/throughline/golden"
)

var update = flag.Bool("update", false, "rewrite golden fixtures from the live encoders")

const (
	hostA    = "3f2b8c1e-9a4d-4e6f-8b21-7c5d0e9f1a23"
	hostB    = "a71c04d2-5e8b-4f39-9c62-1d8e7b3a5f40"
	session1 = "0d9e6f2a-4b7c-4c1e-a8f3-62b5d9e1c047"
	session2 = "e5a1b7c3-2d4f-4a6e-9b8c-0f1e3d5a7c92"
)

var (
	seenA = time.Date(2026, 12, 10, 15, 4, 5, 0, time.UTC)
	seenB = time.Date(2026, 12, 7, 9, 30, 0, 0, time.UTC)
)

var sampleMemory = throughline.Memory{
	URI:           "mem://user/preferences/devbox-tooling",
	Category:      "preferences",
	L0:            "Run every toolchain through devbox; don't install Go or Node globally.",
	L1:            "devbox pins Go, Node, and sqlite per repo. Use `devbox run check` <before> pushing & keep CI on the same pins.",
	L2:            "",
	SourceSession: session1,
	UpdatedAt:     time.Date(2026, 12, 4, 14, 23, 0, 0, time.UTC),
}

// goldenCases is every wire message with the value its fixture pins. new
// returns a pointer to decode the fixture into.
var goldenCases = []struct {
	name  string
	value throughline.Message
	new   func() throughline.Message
}{
	{"register_request", throughline.RegisterRequest{HostID: hostA, Hostname: "workstation"},
		func() throughline.Message { return &throughline.RegisterRequest{} }},
	{"register_response", throughline.RegisterResponse{APIToken: "tl_2c6f1e9b4a7d3c8e5f0a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f6"},
		func() throughline.Message { return &throughline.RegisterResponse{} }},
	{"manifest", throughline.Manifest{
		sampleMemory.URI:                   sampleMemory.ContentHash(),
		"mem://agent/cases/throughline-m0": throughline.Memory{Category: "cases", L0: "M0 landed."}.ContentHash(),
		"mem://user/feedback/no-em-dashes": throughline.Memory{Category: "feedback", L0: "No em dashes."}.ContentHash(),
	}, func() throughline.Message { return &throughline.Manifest{} }},
	{"manifest_response", throughline.ManifestResponse{
		Need:    []string{"mem://agent/cases/throughline-m0", sampleMemory.URI},
		Dropped: []string{"mem://user/events/old-thing"},
	}, func() throughline.Message { return &throughline.ManifestResponse{} }},
	{"memory_batch", throughline.MemoryBatch{Memories: []throughline.Memory{
		sampleMemory,
		{URI: "mem://agent/cases/throughline-m0", Category: "cases", L0: "M0 landed.", L1: "", L2: "", SourceSession: "",
			UpdatedAt: time.Date(2026, 12, 10, 17, 29, 0, 0, time.UTC)},
	}}, func() throughline.Message { return &throughline.MemoryBatch{} }},
	{"remote_memory", throughline.RemoteMemory{
		Host:   throughline.Host{Hostname: "workstation", LastSeen: seenA},
		HostID: hostA,
		Memory: throughline.Memory{
			URI: "mem://@workstation/user/preferences/devbox-tooling", Category: sampleMemory.Category,
			L0: sampleMemory.L0, L1: sampleMemory.L1, L2: sampleMemory.L2,
			SourceSession: sampleMemory.SourceSession, UpdatedAt: sampleMemory.UpdatedAt,
		},
	}, func() throughline.Message { return &throughline.RemoteMemory{} }},
	{"transcript_manifest", throughline.TranscriptManifest{session1: 48213, session2: 7302114},
		func() throughline.Message { return &throughline.TranscriptManifest{} }},
	{"transcript_manifest_response", throughline.TranscriptManifestResponse{Need: []string{session2}},
		func() throughline.Message { return &throughline.TranscriptManifestResponse{} }},
	{"hosts_response", throughline.HostsResponse{Hosts: []throughline.Host{
		{Hostname: "workstation", LastSeen: seenA},
		{Hostname: "laptop", LastSeen: seenB},
	}}, func() throughline.Message { return &throughline.HostsResponse{} }},
	{"search_request", throughline.SearchRequest{Query: "devbox toolchain", Limit: 10},
		func() throughline.Message { return &throughline.SearchRequest{} }},
	{"search_response", throughline.SearchResponse{
		Hosts: []throughline.Host{{Hostname: "workstation", LastSeen: seenA}, {Hostname: "laptop", LastSeen: seenB}},
		Hits: []throughline.Hit{
			{HostID: hostA, Hostname: "workstation", LastSeen: seenA, URI: "mem://@workstation/user/preferences/devbox-tooling",
				Category: "preferences", L0: sampleMemory.L0, Score: 0.512, SourceSession: session1},
			{HostID: hostB, Hostname: "laptop", LastSeen: seenB, URI: "mem://@laptop~a71c04d2/agent/cases/throughline-m0",
				Category: "cases", L0: "M0 landed.", Score: 0.25, SourceSession: ""},
		},
	}, func() throughline.Message { return &throughline.SearchResponse{} }},
	{"error_response", throughline.ErrorResponse{Error: "manifest: invalid local uri \"mem://@x/y\""},
		func() throughline.Message { return &throughline.ErrorResponse{} }},
}

// TestGoldens runs the live encoder and decoder against every fixture: the
// encoder must reproduce the fixture byte for byte, and decoding the fixture
// must yield the pinned value.
func TestGoldens(t *testing.T) {
	for _, tc := range goldenCases {
		t.Run(tc.name, func(t *testing.T) {
			file := tc.name + ".json"
			var buf bytes.Buffer
			if err := throughline.Encode(&buf, tc.value); err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if *update {
				if err := os.WriteFile(filepath.Join("golden", file), buf.Bytes(), 0o644); err != nil {
					t.Fatalf("write golden: %v", err)
				}
				return
			}

			want, err := golden.FS.ReadFile(file)
			if err != nil {
				t.Fatalf("read golden (run with -update to create): %v", err)
			}
			if !bytes.Equal(buf.Bytes(), want) {
				t.Errorf("encoded bytes differ from %s\n got: %s\nwant: %s", file, buf.Bytes(), want)
			}

			got := tc.new()
			if err := throughline.Decode(bytes.NewReader(want), got); err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if gotValue := reflect.ValueOf(got).Elem().Interface(); !reflect.DeepEqual(gotValue, tc.value) {
				t.Errorf("decoded %s = %#v, want %#v", file, gotValue, tc.value)
			}
		})
	}
}

// TestGoldensCoverEveryFixture fails when a fixture has no case, so a stale
// file can't sit in the embedded FS unchecked.
func TestGoldensCoverEveryFixture(t *testing.T) {
	entries, err := golden.FS.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]bool{}
	for _, tc := range goldenCases {
		cases[tc.name+".json"] = true
	}
	for _, e := range entries {
		if !cases[e.Name()] {
			t.Errorf("golden %s has no case in goldenCases", e.Name())
		}
	}
}

// TestContentHashPinned pins the manifest hash for known inputs. Changing
// the hash makes every host resend every memory, so it changes only on
// purpose.
func TestContentHashPinned(t *testing.T) {
	cases := []struct {
		name string
		m    throughline.Memory
		want string
	}{
		{"empty", throughline.Memory{}, "2c34ce1df23b838c5abf2a7f6437cca3d3067ed509ff25f11df6b11b582b51eb"},
		{"sample", sampleMemory, "17bad25b2afbb6f4d7710c06be938c511bdb546191868fef700eb419c58fb5e0"},
		{"no session", throughline.Memory{Category: "cases", L0: "M0 landed."}, "cc78caaddc17fba826f82b50efb327ef5de9a76da0a3832f3ec5427722785dd3"},
	}
	for _, tc := range cases {
		if got := tc.m.ContentHash(); got != tc.want {
			t.Errorf("%s: ContentHash() = %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestContentHashFields(t *testing.T) {
	base := sampleMemory.ContentHash()

	same := sampleMemory
	same.URI = "mem://user/preferences/renamed"
	same.UpdatedAt = same.UpdatedAt.Add(time.Hour)
	if same.ContentHash() != base {
		t.Error("URI or updated_at changed the hash; neither is part of it")
	}

	for name, mutate := range map[string]func(*throughline.Memory){
		"category":       func(m *throughline.Memory) { m.Category = "patterns" },
		"l0":             func(m *throughline.Memory) { m.L0 += "." },
		"l1":             func(m *throughline.Memory) { m.L1 += "." },
		"l2":             func(m *throughline.Memory) { m.L2 = "detail" },
		"source_session": func(m *throughline.Memory) { m.SourceSession = session2 },
	} {
		m := sampleMemory
		mutate(&m)
		if m.ContentHash() == base {
			t.Errorf("changing %s left the hash unchanged", name)
		}
	}

	a := throughline.Memory{Category: "cases", L0: "ab", L1: ""}
	b := throughline.Memory{Category: "cases", L0: "a", L1: "b"}
	if a.ContentHash() == b.ContentHash() {
		t.Error("moving bytes between fields left the hash unchanged")
	}
}

func TestQualifiedURIRoundTrip(t *testing.T) {
	for _, tc := range []struct{ label, local, want string }{
		{"workstation", "mem://user/preferences/devbox", "mem://@workstation/user/preferences/devbox"},
		{"laptop~a71c04d2", "mem://agent/cases/x", "mem://@laptop~a71c04d2/agent/cases/x"},
		{"build-01.home.arpa", "mem://user/events/y", "mem://@build-01.home.arpa/user/events/y"},
	} {
		got, err := throughline.QualifyURI(tc.label, tc.local)
		if err != nil || got != tc.want {
			t.Errorf("QualifyURI(%q, %q) = %q, %v; want %q", tc.label, tc.local, got, err, tc.want)
			continue
		}
		label, local, err := throughline.ParseQualifiedURI(got)
		if err != nil || label != tc.label || local != tc.local {
			t.Errorf("ParseQualifiedURI(%q) = %q, %q, %v", got, label, local, err)
		}
		if !throughline.IsQualifiedURI(got) || throughline.IsQualifiedURI(tc.local) {
			t.Errorf("IsQualifiedURI misclassified %q or %q", got, tc.local)
		}
	}
}

func TestQualifiedURIRejects(t *testing.T) {
	for _, uri := range []string{
		"mem://user/preferences/devbox", // local
		"mem://@workstation",            // no path
		"mem://@/user/x",                // empty label
		"mem://@work station/user/x",    // space in label
		"mem://@laptop~A71C04D2/user/x", // uppercase host_id prefix
		"mem://@laptop~a71c/user/x",     // short host_id prefix
		"mem://@laptop/@other/user/x",   // nested qualification
		"mem://@laptop/user/x y",        // whitespace in path
		"mem://@-laptop/user/x",         // hostname starts with '-'
	} {
		if _, _, err := throughline.ParseQualifiedURI(uri); err == nil {
			t.Errorf("ParseQualifiedURI(%q) accepted", uri)
		}
	}
	if _, err := throughline.QualifyURI("workstation", "mem://@other/user/x"); err == nil {
		t.Error("QualifyURI accepted an already-qualified URI")
	}
}

func TestValidSessionID(t *testing.T) {
	if !throughline.ValidSessionID(session1) {
		t.Errorf("ValidSessionID(%q) = false", session1)
	}
	for _, id := range []string{
		strings.ToUpper(session1),
		"",
		"../../etc/passwd",
		session1 + ".jsonl",
		"0d9e6f2a4b7c4c1ea8f362b5d9e1c047",
		"0d9e6f2a-4b7c-4c1e-a8f3-62b5d9e1c04",
	} {
		if throughline.ValidSessionID(id) {
			t.Errorf("ValidSessionID(%q) = true", id)
		}
	}
}

func TestDecodeRejects(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		into throughline.Message
	}{
		{"trailing data", `{"query":"x","limit":1}{}`, &throughline.SearchRequest{}},
		{"empty query", `{"query":"","limit":1}`, &throughline.SearchRequest{}},
		{"bad host_id", `{"host_id":"not-a-uuid","hostname":"workstation"}`, &throughline.RegisterRequest{}},
		{"bad hostname", `{"host_id":"` + hostA + `","hostname":"work/station"}`, &throughline.RegisterRequest{}},
		{"qualified uri in manifest", `{"mem://@x/user/a":"` + strings.Repeat("0", 64) + `"}`, &throughline.Manifest{}},
		{"short hash", `{"mem://user/a":"abc"}`, &throughline.Manifest{}},
		{"bad source_session", `{"memories":[{"uri":"mem://user/a","category":"cases","source_session":"../x"}]}`, &throughline.MemoryBatch{}},
		{"empty category", `{"memories":[{"uri":"mem://user/a","category":""}]}`, &throughline.MemoryBatch{}},
		{"bad transcript id", `{"../x":10}`, &throughline.TranscriptManifest{}},
		{"negative size", `{"` + session1 + `":-1}`, &throughline.TranscriptManifest{}},
		{"local uri in hit", `{"hosts":[],"hits":[{"host_id":"` + hostA + `","hostname":"w","uri":"mem://user/a"}]}`, &throughline.SearchResponse{}},
		{"not json", `nope`, &throughline.SearchRequest{}},
	} {
		if err := throughline.Decode(strings.NewReader(tc.body), tc.into); err == nil {
			t.Errorf("%s: Decode accepted %s", tc.name, tc.body)
		}
	}
}

func TestDecodeIgnoresUnknownFields(t *testing.T) {
	var r throughline.SearchRequest
	if err := throughline.Decode(strings.NewReader(`{"query":"x","limit":2,"added_later":true}`), &r); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if r.Query != "x" || r.Limit != 2 {
		t.Errorf("decoded %+v", r)
	}
}

func TestEncodeRejectsInvalid(t *testing.T) {
	if err := throughline.Encode(&bytes.Buffer{}, throughline.SearchRequest{}); err == nil {
		t.Error("Encode accepted an empty query")
	}
}
