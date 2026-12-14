package server

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/lazypower/continuity/internal/remote"
	"github.com/lazypower/continuity/throughline"
)

// remoteSearchTimeout bounds the wait for other hosts' hits, so an
// unreachable throughline costs search half a second at most.
const remoteSearchTimeout = 500 * time.Millisecond

// remoteFetchTimeout bounds show and status calls, which a person or agent
// asked for explicitly.
const remoteFetchTimeout = 5 * time.Second

// SetThroughline connects the server to throughline through syncer. Without
// it, or while config.toml has no [throughline] section, every throughline
// path is off and no network call is made.
func (s *Server) SetThroughline(syncer *remote.Syncer, projectsDir, cacheDir string) {
	s.remote = syncer
	s.projectsDir = projectsDir
	s.transcriptCache = cacheDir
}

// remoteClient returns a client when this host is registered, else nil.
func (s *Server) remoteClient() *remote.Client {
	if s.remote == nil {
		return nil
	}
	return s.remote.Client()
}

// searchRemote asks throughline for other hosts' hits. It returns nil when
// this host is not registered.
func (s *Server) searchRemote(ctx context.Context, query, category string, limit int) *remote.SearchSection {
	client := s.remoteClient()
	if client == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, remoteSearchTimeout)
	defer cancel()

	out := &remote.SearchSection{Status: "ok", Hosts: []throughline.Host{}, Results: []remote.SearchHit{}}
	resp, err := client.Search(ctx, query, limit)
	if err != nil {
		out.Status, out.Error = remoteErrorStatus(err), err.Error()
		return out
	}
	out.Hosts = resp.Hosts
	for _, h := range resp.Hits {
		if category != "" && h.Category != category {
			continue
		}
		out.Results = append(out.Results, remote.SearchHit{
			URI: h.URI, HostID: h.HostID, Hostname: h.Hostname, LastSeen: h.LastSeen,
			Category: h.Category, L0Abstract: h.L0, Score: h.Score, SourceSession: h.SourceSession,
		})
	}
	return out
}

func remoteErrorStatus(err error) string {
	switch {
	case errors.Is(err, remote.ErrUnauthorized):
		return "unauthorized"
	case errors.Is(err, remote.ErrUnreachable), errors.Is(err, context.DeadlineExceeded):
		return "unreachable"
	default:
		return "error"
	}
}

func remoteErrorHTTP(err error) int {
	switch remoteErrorStatus(err) {
	case "unauthorized", "unreachable":
		return http.StatusBadGateway
	default:
		return http.StatusNotFound
	}
}

// handleShowRemote serves GET /api/memories for a host-qualified URI with the
// same fields as a local memory, plus where it came from.
func (s *Server) handleShowRemote(w http.ResponseWriter, r *http.Request, uri string) {
	client := s.remoteClient()
	if client == nil {
		jsonError(w, "remote memory requested but this host is not registered with throughline", http.StatusNotFound)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), remoteFetchTimeout)
	defer cancel()
	m, err := client.Show(ctx, uri)
	if err != nil {
		jsonError(w, err.Error(), remoteErrorHTTP(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]any{
		"uri":            m.URI,
		"category":       m.Category,
		"node_type":      "leaf",
		"summary":        m.L0,
		"body":           m.L1,
		"detail":         m.L2,
		"updated_at":     m.UpdatedAt.UnixMilli(),
		"source_session": m.SourceSession,
		"remote":         true,
		"host_id":        m.HostID,
		"hostname":       m.Hostname,
		"last_seen":      m.LastSeen,
	})
}

// handleTranscript serves GET /api/memories/transcript?uri=: a local file
// path for the transcript behind a memory, local or remote. This host's copy
// wins; otherwise throughline's copy is downloaded to the cache.
func (s *Server) handleTranscript(w http.ResponseWriter, r *http.Request) {
	uri := r.URL.Query().Get("uri")
	if uri == "" {
		jsonError(w, "uri parameter required", http.StatusBadRequest)
		return
	}
	client := s.remoteClient()

	var session string
	if throughline.IsQualifiedURI(uri) {
		if client == nil {
			jsonError(w, "remote memory requested but this host is not registered with throughline", http.StatusNotFound)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), remoteFetchTimeout)
		m, err := client.Show(ctx, uri)
		cancel()
		if err != nil {
			jsonError(w, err.Error(), remoteErrorHTTP(err))
			return
		}
		session = m.SourceSession
	} else {
		node, err := s.db.GetNodeByURI(uri)
		if err != nil {
			log.Printf("transcript: %v", err)
			jsonError(w, "internal error", http.StatusInternalServerError)
			return
		}
		if node == nil {
			jsonError(w, "memory not found", http.StatusNotFound)
			return
		}
		session = node.SourceSession
	}
	if session == "" {
		jsonError(w, "this memory names no session; the memory is all there is", http.StatusNotFound)
		return
	}
	if !throughline.ValidSessionID(session) {
		jsonError(w, "this memory's session is not a transcript id; the memory is all there is", http.StatusNotFound)
		return
	}

	// Not r.Context(): a download the caller gave up on still finishes into
	// the cache, so the retry is instant.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 10*time.Minute)
	defer cancel()
	path, err := remote.ResolveTranscript(ctx, client, s.projectsDir, s.transcriptCache, session)
	if err != nil {
		jsonError(w, "transcript "+session+" unavailable: "+err.Error(), http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]string{"uri": uri, "session_id": session, "path": path})
}

// handleThroughlineStatus serves GET /api/throughline for the health panel:
// registration, the last reconcile, and other hosts' last-seen times.
func (s *Server) handleThroughlineStatus(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{"registered": false}
	if s.remote != nil {
		status := s.remote.Status()
		status.Registered = s.remote.Client() != nil
		out["registered"] = status.Registered
		out["reconcile"] = status
	}
	if client := s.remoteClient(); client != nil {
		ctx, cancel := context.WithTimeout(r.Context(), remoteFetchTimeout)
		defer cancel()
		hosts, err := client.Hosts(ctx)
		if err != nil {
			out["hosts_status"], out["hosts_error"] = remoteErrorStatus(err), err.Error()
		} else {
			out["hosts_status"], out["hosts"] = "ok", hosts
		}
	}
	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, out)
}

// handleThroughlineReconcile serves POST /api/throughline/reconcile, which
// register calls: reconcile memories now and report, then upload transcripts
// in the background.
func (s *Server) handleThroughlineReconcile(w http.ResponseWriter, r *http.Request) {
	if s.remote == nil || s.remote.Client() == nil {
		jsonError(w, "not registered with throughline", http.StatusConflict)
		return
	}
	report, err := s.remote.Reconcile(r.Context(), false)
	if err != nil {
		jsonError(w, err.Error(), remoteErrorHTTP(err))
		return
	}
	s.remote.Trigger()
	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, report)
}
