// Package remotetest is a fake throughline server for continuity's tests. It
// speaks the wire contract through the same codec as the real server, keeps
// one mirror, and answers search, show, and hosts from canned values.
package remotetest

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lazypower/continuity/throughline"
)

// Token is the host API token the fake accepts.
const Token = "tlh_test"

// Fake is a running fake throughline.
type Fake struct {
	URL string

	mu          sync.Mutex
	mirror      map[string]throughline.Memory
	transcripts map[string][]byte

	// Canned answers; set before the call that reads them.
	Search throughline.SearchResponse
	Shown  map[string]throughline.RemoteMemory
	Hosts  []throughline.Host

	// Delay stalls every request, to exercise client timeouts.
	Delay time.Duration
	// Calls counts requests by path.
	Calls map[string]int
}

// New starts a fake and stops it when the test ends.
func New(t *testing.T) *Fake {
	t.Helper()
	f := &Fake{
		mirror:      map[string]throughline.Memory{},
		transcripts: map[string][]byte{},
		Shown:       map[string]throughline.RemoteMemory{},
		Search:      throughline.SearchResponse{Hosts: []throughline.Host{}, Hits: []throughline.Hit{}},
		Calls:       map[string]int{},
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	f.URL = srv.URL
	return f
}

// Mirror returns the stored memories by URI.
func (f *Fake) Mirror() map[string]throughline.Memory {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]throughline.Memory, len(f.mirror))
	for k, v := range f.mirror {
		out[k] = v
	}
	return out
}

// Transcript returns an uploaded transcript.
func (f *Fake) Transcript(id string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.transcripts[id]
	return b, ok
}

// PutTranscript stores a transcript as if another host had uploaded it.
func (f *Fake) PutTranscript(id string, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.transcripts[id] = body
}

// CallCount returns how many requests reached path.
func (f *Fake) CallCount(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.Calls[path]
}

func (f *Fake) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.Calls[r.URL.Path]++
	delay := f.Delay
	f.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}

	if r.Header.Get("Authorization") != "Bearer "+Token && r.URL.Path != throughline.PathRegister {
		w.WriteHeader(http.StatusUnauthorized)
		_ = throughline.Encode(w, throughline.ErrorResponse{Error: "unauthorized"})
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.URL.Path == throughline.PathRegister:
		var req throughline.RegisterRequest
		if !decode(w, r, &req) {
			return
		}
		_ = throughline.Encode(w, throughline.RegisterResponse{APIToken: Token})
	case r.URL.Path == throughline.PathManifest:
		var m throughline.Manifest
		if !decode(w, r, &m) {
			return
		}
		resp := throughline.ManifestResponse{Need: []string{}, Dropped: []string{}}
		for uri := range f.mirror {
			if _, ok := m[uri]; !ok {
				delete(f.mirror, uri)
				resp.Dropped = append(resp.Dropped, uri)
			}
		}
		for uri, hash := range m {
			if have, ok := f.mirror[uri]; !ok || have.ContentHash() != hash {
				resp.Need = append(resp.Need, uri)
			}
		}
		sort.Strings(resp.Need)
		sort.Strings(resp.Dropped)
		_ = throughline.Encode(w, resp)
	case r.URL.Path == throughline.PathMemories:
		var b throughline.MemoryBatch
		if !decode(w, r, &b) {
			return
		}
		for _, m := range b.Memories {
			f.mirror[m.URI] = m
		}
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Path == throughline.PathTranscriptManifest:
		var m throughline.TranscriptManifest
		if !decode(w, r, &m) {
			return
		}
		need := []string{}
		for id, size := range m {
			if have, ok := f.transcripts[id]; !ok || int64(len(have)) != size {
				need = append(need, id)
			}
		}
		sort.Strings(need)
		_ = throughline.Encode(w, throughline.TranscriptManifestResponse{Need: need})
	case strings.HasPrefix(r.URL.Path, throughline.PathTranscripts):
		id := strings.TrimPrefix(r.URL.Path, throughline.PathTranscripts)
		if !throughline.ValidSessionID(id) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.Method == http.MethodPut {
			b, _ := io.ReadAll(r.Body)
			f.transcripts[id] = b
			w.WriteHeader(http.StatusNoContent)
			return
		}
		b, ok := f.transcripts[id]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_ = throughline.Encode(w, throughline.ErrorResponse{Error: "not found"})
			return
		}
		_, _ = w.Write(b)
	case r.URL.Path == throughline.PathSearch:
		var req throughline.SearchRequest
		if !decode(w, r, &req) {
			return
		}
		_ = throughline.Encode(w, f.Search)
	case r.URL.Path == throughline.PathMemory:
		m, ok := f.Shown[r.URL.Query().Get("uri")]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_ = throughline.Encode(w, throughline.ErrorResponse{Error: "not found"})
			return
		}
		_ = throughline.Encode(w, m)
	case r.URL.Path == throughline.PathHosts:
		_ = throughline.Encode(w, throughline.HostsResponse{Hosts: append([]throughline.Host{}, f.Hosts...)})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func decode(w http.ResponseWriter, r *http.Request, m throughline.Message) bool {
	if err := throughline.Decode(r.Body, m); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = throughline.Encode(w, throughline.ErrorResponse{Error: err.Error()})
		return false
	}
	return true
}
