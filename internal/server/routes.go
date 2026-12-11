package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/lazypower/continuity/internal/engine"
	"github.com/lazypower/continuity/internal/remote"
	"github.com/lazypower/continuity/internal/store"
	"github.com/lazypower/continuity/throughline"
)

// encodeJSON writes v as a JSON response body, logging an encode failure rather
// than dropping it silently so a truncated or failed response is debuggable (L1).
func encodeJSON(w http.ResponseWriter, v any) {
	enc := json.NewEncoder(w)
	if err := enc.Encode(v); err != nil {
		log.Printf("routes: encode response: %v", err)
	}
}

// jsonError writes a JSON error response with proper Content-Type and encoding.
// Prefer this over http.Error for consistent JSON responses.
func jsonError(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	encodeJSON(w, map[string]string{"error": msg})
}

func (s *Server) handleSessionInit(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SessionID string `json:"session_id"`
		Project   string `json:"project"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.SessionID == "" {
		jsonError(w, "session_id required", http.StatusBadRequest)
		return
	}

	sess, err := s.db.InitSession(req.SessionID, req.Project)
	if err != nil {
		log.Printf("init session: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]any{
		"session_id": sess.SessionID,
		"status":     sess.Status,
		"tool_count": sess.ToolCount,
	})
}

func (s *Server) handleAddObservation(w http.ResponseWriter, r *http.Request) {
	sessionID := chi.URLParam(r, "sessionID")

	var req struct {
		ToolName     string `json:"tool_name"`
		ToolInput    string `json:"tool_input"`
		ToolResponse string `json:"tool_response"`
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		jsonError(w, "read body failed", http.StatusBadRequest)
		return
	}
	if err := json.Unmarshal(body, &req); err != nil {
		jsonError(w, "invalid json", http.StatusBadRequest)
		return
	}

	// ToolInput and ToolResponse are still accepted on the wire so an older hook
	// binary keeps working, but they are deliberately not persisted — nothing
	// reads them. See store.AddObservation.
	if err := s.db.AddObservation(sessionID, req.ToolName); err != nil {
		log.Printf("add observation: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}

	// Also increment tool count on the session
	s.db.IncrementToolCount(sessionID)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	encodeJSON(w, map[string]string{"status": "ok"})
}

func (s *Server) handleCompleteSession(w http.ResponseWriter, r *http.Request) {
	sessionID := chi.URLParam(r, "sessionID")

	if err := s.db.CompleteSession(sessionID); err != nil {
		// Not finding an active session is not a server error — the session
		// may have already been completed or never existed. Log but return OK.
		log.Printf("complete session: %v", err)
		w.Header().Set("Content-Type", "application/json")
		encodeJSON(w, map[string]string{"status": "ok"})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]string{"status": "completed"})
}

func (s *Server) handleEndSession(w http.ResponseWriter, r *http.Request) {
	sessionID := chi.URLParam(r, "sessionID")

	if err := s.db.EndSession(sessionID); err != nil {
		log.Printf("end session: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}
	// A finished session is new transcript and maybe new memories to push.
	if s.remote != nil {
		s.remote.Trigger()
	}

	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]string{"status": "ended"})
}

// StatusExtractionDisabled is the response status returned by
// POST /api/sessions/{id}/extract when automatic extraction is off and the
// request is not forced. It is a stable part of the HTTP contract — asserted by
// the route tests and consumed by `continuity extract` — not merely a string the
// CLI happens to recognize.
const StatusExtractionDisabled = "extraction_disabled"

func (s *Server) handleExtractSession(w http.ResponseWriter, r *http.Request) {
	sessionID := chi.URLParam(r, "sessionID")

	var req struct {
		TranscriptPath string `json:"transcript_path"`
		Force          bool   `json:"force"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "invalid json", http.StatusBadRequest)
		return
	}

	if s.engine == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		encodeJSON(w, map[string]string{"error": "engine not configured"})
		return
	}

	// Auto session extraction is OFF by default: its usefulness is unmeasured and
	// its writes are not provenance-distinguishable from authored ones. The
	// Stop/SessionEnd hooks call this with force=false — skip them so the ambient
	// transcript-inference path stays off. An explicit `continuity extract --force`
	// (force=true) is the manual override and still runs. The signal ("remember
	// this") path is a separate endpoint and unaffected.
	//
	// Relational profiling is decoupled from that gate (#78): it merges into a
	// single system-owned node, never creates arbitrary memories, and its
	// provenance is unambiguous — so a relational-only job is enqueued here
	// instead of freezing the profile with the rest of the pipeline.
	// CONTINUITY_RELATIONAL_AUTO=false (SetRelationalAuto) restores the full skip.
	if !s.autoExtract && !req.Force {
		resp := map[string]string{"status": StatusExtractionDisabled}
		if s.relationalAuto && req.TranscriptPath != "" {
			if err := s.db.EnqueueExtraction(sessionID, "relational", req.TranscriptPath, false); err != nil {
				// Non-fatal: memory extraction was skipped either way; the profile
				// update is lost for this session only, and loudly — both in the
				// server log AND in the response, so the CLI can tell the user
				// instead of reporting the plain disabled status as if nothing
				// was expected to happen.
				log.Printf("enqueue relational extraction for %s: %v", sessionID, err)
				resp["relational"] = "error"
			} else {
				s.wakeExtractionWorker()
				resp["relational"] = "extracting"
			}
		}
		w.Header().Set("Content-Type", "application/json")
		encodeJSON(w, resp)
		return
	}

	// Durable enqueue — the worker drains the queue and deletes each row only on
	// success, so a crash or restart mid-extraction replays instead of losing the
	// session (H1).
	if err := s.db.EnqueueExtraction(sessionID, "session", req.TranscriptPath, req.Force); err != nil {
		log.Printf("enqueue extraction for %s: %v", sessionID, err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}
	s.wakeExtractionWorker()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	encodeJSON(w, map[string]string{"status": "extracting"})
}

func (s *Server) handleSignal(w http.ResponseWriter, r *http.Request) {
	sessionID := chi.URLParam(r, "sessionID")

	var req struct {
		Prompt string `json:"prompt"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.Prompt == "" {
		jsonError(w, "prompt required", http.StatusBadRequest)
		return
	}

	if s.engine == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		encodeJSON(w, map[string]string{"error": "engine not configured"})
		return
	}

	// Durable enqueue (H1) — see handleExtractSession.
	if err := s.db.EnqueueExtraction(sessionID, "signal", req.Prompt, false); err != nil {
		log.Printf("enqueue signal for %s: %v", sessionID, err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}
	s.wakeExtractionWorker()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	encodeJSON(w, map[string]string{"status": "processing"})
}

// handleUnmarkEmptyExtractions clears extracted_at on every session marked
// as extracted but with zero memories attributed. This is the backfill path
// for sessions that were silently locked out by the pre-fix mark-on-skip
// bug. Returns the number of sessions unmarked.
func (s *Server) handleUnmarkEmptyExtractions(w http.ResponseWriter, r *http.Request) {
	n, err := s.db.UnmarkEmptyExtractions()
	if err != nil {
		log.Printf("unmark empty extractions: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]any{
		"status":   "ok",
		"unmarked": n,
	})
}

// pruneWriteDeadline is how long a prune response may take to produce. It must
// exceed the server's global WriteTimeout because VACUUM is the one endpoint
// whose work is legitimately measured in minutes; it is matched by the CLI's
// maintenance-client timeout so neither side abandons the other.
const pruneWriteDeadline = 30 * time.Minute

// handlePrune reclaims spent observations and optionally compacts the database
// file. Routed through the server rather than run against the file directly
// because the daemon owns the write connection — VACUUM from a second process
// would contend with it.
//
// dry_run reports what would be reclaimed without deleting. vacuum=false skips
// compaction, which is the slow half and needs free space roughly equal to the
// current file size.
func (s *Server) handlePrune(w http.ResponseWriter, r *http.Request) {
	dryRun := r.URL.Query().Get("dry_run") == "true"
	doVacuum := r.URL.Query().Get("vacuum") != "false"

	// The server's global WriteTimeout is 30s, but VACUUM on a multi-gigabyte
	// database is minutes of work. Without extending the deadline the compaction
	// would succeed while the response was discarded, leaving the operator with
	// a transport error after waiting out a destructive maintenance operation.
	if !dryRun && doVacuum {
		if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(pruneWriteDeadline)); err != nil {
			log.Printf("prune: could not extend write deadline (%v) — a long VACUUM may not report back", err)
		}
	}

	before := s.db.SizeOnDisk()

	if dryRun {
		n, err := engine.CountSpentObservations(s.db)
		if err != nil {
			log.Printf("prune dry-run: %v", err)
			jsonError(w, "internal error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		encodeJSON(w, map[string]any{
			"status":       "ok",
			"dry_run":      true,
			"reclaimable":  n,
			"bytes_before": before,
		})
		return
	}

	pruned, err := engine.PruneObservations(s.db)
	if err != nil {
		log.Printf("prune: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}

	vacuumed := false
	if doVacuum {
		if err := s.db.Vacuum(); err != nil {
			// The delete already succeeded and is the durable half — report it
			// rather than failing the whole call over reclaiming file space.
			log.Printf("prune: vacuum failed after pruning %d observation(s): %v", pruned, err)
		} else {
			vacuumed = true
		}
	}

	after := s.db.SizeOnDisk()
	log.Printf("prune: reclaimed %d observation(s), %d → %d bytes (vacuum: %t)", pruned, before, after, vacuumed)

	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]any{
		"status":       "ok",
		"pruned":       pruned,
		"vacuumed":     vacuumed,
		"bytes_before": before,
		"bytes_after":  after,
	})
}

func (s *Server) handleGetMemory(w http.ResponseWriter, r *http.Request) {
	uri := r.URL.Query().Get("uri")
	if uri == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		encodeJSON(w, map[string]string{"error": "uri parameter required"})
		return
	}
	includeRetracted := r.URL.Query().Get("include_retracted") == "true"

	if throughline.IsQualifiedURI(uri) {
		s.handleShowRemote(w, r, uri)
		return
	}

	node, err := s.db.GetNodeByURI(uri)
	if err != nil {
		log.Printf("get memory: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}
	if node == nil {
		jsonError(w, "memory not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	// Retracted memory without --include-retracted: surface metadata only.
	// Reason and content fields are *absent*, not empty/null/redacted, so consumers
	// don't have to disambiguate "no content given" from "content hidden by contract."
	// See issue #12 / RFC: "confronting your own past retraction should be a
	// deliberate act, not a passive notification."
	if node.IsRetracted() && !includeRetracted {
		out := map[string]any{
			"uri":           node.URI,
			"category":      node.Category,
			"node_type":     node.NodeType,
			"retracted":     true,
			"tombstoned_at": *node.TombstonedAt,
			"created_at":    node.CreatedAt,
			"updated_at":    node.UpdatedAt,
		}
		if node.SupersededBy != "" {
			out["superseded_by"] = node.SupersededBy
		}
		encodeJSON(w, out)
		return
	}

	out := map[string]any{
		"uri":          node.URI,
		"category":     node.Category,
		"node_type":    node.NodeType,
		"summary":      node.L0Abstract,
		"body":         node.L1Overview,
		"detail":       node.L2Content,
		"relevance":    node.Relevance,
		"created_at":   node.CreatedAt,
		"updated_at":   node.UpdatedAt,
		"access_count": node.AccessCount,
	}
	if node.IsRetracted() {
		out["retracted"] = true
		out["tombstoned_at"] = *node.TombstonedAt
		out["tombstone_reason"] = node.TombstoneReason
		if node.SupersededBy != "" {
			out["superseded_by"] = node.SupersededBy
		}
	}

	// This fetch IS the use event (ADR-001 §2): payloads live only behind
	// this endpoint, so reaching L1/L2 is a deliberate act — the single path
	// that refreshes relevance. The response above reflects the node's state
	// at fetch time (pre-refresh). Tombstones are excluded: retracted nodes
	// appear on no surface, so "use" is meaningless for them and a fetch
	// must not brighten what the operator retracted.
	//
	// The deepened event is gated on RecordUse succeeding: journal and node
	// state must agree on whether a use happened (Codex round 1, P2). The
	// READ itself stays fail-open — the user gets their memory even when the
	// bookkeeping write hiccups; only the accounting fails closed.
	if node.NodeType == "leaf" && !node.IsRetracted() {
		if err := s.db.RecordUse(node.URI); err != nil {
			log.Printf("get memory: record use for %s: %v (deepened not journaled)", node.URI, err)
		} else {
			s.events.record("deepened", "", node.URI, r.URL.Query().Get("session_id"))
		}
	}

	encodeJSON(w, out)
}

func (s *Server) handleRemember(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Category             string `json:"category"`
		Name                 string `json:"name"`
		Summary              string `json:"summary"`
		Body                 string `json:"body"`
		Detail               string `json:"detail"`
		SessionID            string `json:"session_id"`
		AcknowledgeRetracted bool   `json:"acknowledge_retracted"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.Category == "" || req.Name == "" || req.Summary == "" || req.Body == "" {
		jsonError(w, "category, name, summary, and body are required", http.StatusBadRequest)
		return
	}

	if s.engine == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		encodeJSON(w, map[string]string{"error": "engine not configured"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	uri, created, err := s.engine.Remember(ctx, engine.RememberInput{
		Category:             req.Category,
		Name:                 req.Name,
		Summary:              req.Summary,
		Body:                 req.Body,
		Detail:               req.Detail,
		SessionID:            req.SessionID,
		AcknowledgeRetracted: req.AcknowledgeRetracted,
	})
	if err != nil {
		// Dedup-against-retracted gate fired. Surface URIs only — reasons stay
		// sequestered behind --include-retracted. Operator-side log already
		// captured URI hashes in the engine layer.
		if isMatch, uris := engine.IsRetractedMatch(err); isMatch {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			encodeJSON(w, map[string]any{
				"status":       "matches_retracted",
				"matched_uris": uris,
				"hint":         "inspect each with `continuity show <uri> --include-retracted` before proceeding; pass --acknowledge-retracted to override",
			})
			return
		}
		// Genuine user-input validation errors (bad category, missing field,
		// out-of-bounds tier, retracted slug collision) are safe to surface
		// verbatim. Internal failures stay generic — logged, not leaked.
		if isValidation, msg := engine.IsValidationError(err); isValidation {
			jsonError(w, msg, http.StatusBadRequest)
			return
		}
		log.Printf("remember: %v", err)
		jsonError(w, "failed to store memory", http.StatusBadRequest)
		return
	}

	status := "updated"
	code := http.StatusOK
	if created {
		status = "created"
		code = http.StatusCreated
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	encodeJSON(w, map[string]string{"status": status, "uri": uri})
}

func (s *Server) handleRetract(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URI          string `json:"uri"`
		Reason       string `json:"reason"`
		SupersededBy string `json:"superseded_by"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.URI == "" {
		jsonError(w, "uri is required", http.StatusBadRequest)
		return
	}
	if req.Reason == "" {
		jsonError(w, "reason is required", http.StatusBadRequest)
		return
	}

	if s.engine == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		encodeJSON(w, map[string]string{"error": "engine not configured"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	newly, err := s.engine.Retract(ctx, engine.RetractInput{
		URI:          req.URI,
		Reason:       req.Reason,
		SupersededBy: req.SupersededBy,
	})
	if err != nil {
		if isValidation, msg := engine.IsValidationError(err); isValidation {
			jsonError(w, msg, http.StatusBadRequest)
			return
		}
		log.Printf("retract: %v", err)
		jsonError(w, "failed to retract memory", http.StatusBadRequest)
		return
	}

	status := "retracted"
	if !newly {
		status = "already_retracted"
	}

	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]any{
		"status":        status,
		"uri":           req.URI,
		"superseded_by": req.SupersededBy,
	})
}

// handlePin marks a memory as an operator pin (declared contract). Idempotent.
//
// Pins are store-native: they only stamp pinned_at and require neither an LLM nor
// an embedder. The handler therefore depends on s.db (always present) rather than
// s.engine (nil when no LLM is configured — a supported config). Routing pins
// through the engine would have made them 503 for exactly the Ollama-free
// operators the feature serves.
func (s *Server) handlePin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URI string `json:"uri"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.URI == "" {
		jsonError(w, "uri is required", http.StatusBadRequest)
		return
	}
	if !strings.HasPrefix(req.URI, "mem://") {
		jsonError(w, fmt.Sprintf("invalid URI %q: must start with mem://", req.URI), http.StatusBadRequest)
		return
	}

	newly, err := s.db.PinNode(req.URI)
	if err != nil {
		var pve *store.PinValidationError
		if errors.As(err, &pve) {
			jsonError(w, pve.Message, http.StatusBadRequest)
			return
		}
		log.Printf("pin: %v", err)
		jsonError(w, "failed to pin memory", http.StatusBadRequest)
		return
	}

	status := "pinned"
	if !newly {
		status = "already_pinned"
	}
	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]any{"status": status, "uri": req.URI})
}

// handleUnpin clears an operator pin. Idempotent. Store-native (see handlePin).
func (s *Server) handleUnpin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URI string `json:"uri"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.URI == "" {
		jsonError(w, "uri is required", http.StatusBadRequest)
		return
	}
	if !strings.HasPrefix(req.URI, "mem://") {
		jsonError(w, fmt.Sprintf("invalid URI %q: must start with mem://", req.URI), http.StatusBadRequest)
		return
	}

	newly, err := s.db.UnpinNode(req.URI)
	if err != nil {
		var pve *store.PinValidationError
		if errors.As(err, &pve) {
			jsonError(w, pve.Message, http.StatusBadRequest)
			return
		}
		log.Printf("unpin: %v", err)
		jsonError(w, "failed to unpin memory", http.StatusBadRequest)
		return
	}

	status := "unpinned"
	if !newly {
		status = "not_pinned"
	}
	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]any{"status": status, "uri": req.URI})
}

// handleListPinned returns the live (non-retracted) operator pins, oldest first.
// This is the data behind the UI's cold-boot injection view — what the agent
// wakes up with in the Pinned section.
func (s *Server) handleListPinned(w http.ResponseWriter, r *http.Request) {
	pinned, err := s.db.ListPinned()
	if err != nil {
		log.Printf("list pinned: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}

	type pinJSON struct {
		URI        string  `json:"uri"`
		Category   string  `json:"category"`
		L0Abstract string  `json:"l0_abstract"`
		L1Overview string  `json:"l1_overview,omitempty"`
		Relevance  float64 `json:"relevance"`
		PinnedAt   int64   `json:"pinned_at"`
	}

	out := make([]pinJSON, 0, len(pinned))
	for _, p := range pinned {
		pj := pinJSON{
			URI:        p.URI,
			Category:   p.Category,
			L0Abstract: p.L0Abstract,
			L1Overview: p.L1Overview,
			Relevance:  p.Relevance,
		}
		if p.PinnedAt != nil {
			pj.PinnedAt = *p.PinnedAt
		}
		out = append(out, pj)
	}

	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]any{
		"count": len(out),
		"pins":  out,
	})
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query().Get("q")
	if query == "" {
		jsonError(w, "q parameter required", http.StatusBadRequest)
		return
	}

	mode := r.URL.Query().Get("mode")
	if mode == "" {
		mode = "find"
	}

	limit := 10
	if l := r.URL.Query().Get("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > 100 {
		limit = 100
	}

	category := r.URL.Query().Get("category")
	localOnly := r.URL.Query().Get("local_only") == "true"

	if s.engine == nil || s.engine.Embedder == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		encodeJSON(w, map[string]string{"error": "search not available — no embedder configured"})
		return
	}

	// Fail closed on a vector-identity mismatch: the active embedder is
	// incompatible with the corpus's vector space, so any similarity score would
	// be meaningless (cosine across dimensions is 0). Surface the repair path
	// instead of silently returning noise.
	if locked, reason := s.engine.VectorIdentityLocked(); locked {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		encodeJSON(w, map[string]string{"error": reason})
		return
	}

	opts := engine.SearchOpts{
		Limit:    limit,
		Category: category,
	}

	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()

	// Other hosts' hits are fetched alongside local search and appended
	// after it; they are never stored and never reranked.
	remoteCh := make(chan *remote.SearchSection, 1)
	if localOnly {
		remoteCh <- nil
	} else {
		go func() { remoteCh <- s.searchRemote(ctx, query, category, limit) }()
	}

	var results []engine.SearchResult
	var err error

	switch mode {
	case "search":
		results, err = engine.Search(ctx, s.db, s.engine.Embedder, s.engine.LLM, query, opts)
	default:
		results, err = engine.Find(ctx, s.db, s.engine.Embedder, query, opts)
	}

	if err != nil {
		log.Printf("search: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}

	// Search returns pointers, not payloads (ADR-001 §2): L0 + URI only.
	// L1/L2 live behind GET /api/memories, so consuming a hit's payload is a
	// deliberate fetch — the use event the touch split counts. Returning L1
	// here was the drift from the original tiering design; with it, an agent
	// could consume payloads invisibly to shown/used accounting.
	// Relevance stays in the response as node metadata (it is no longer a
	// score input — see engine.Find).
	type resultJSON struct {
		URI        string  `json:"uri"`
		Category   string  `json:"category"`
		L0Abstract string  `json:"l0_abstract"`
		Score      float64 `json:"score"`
		Similarity float64 `json:"similarity"`
		Relevance  float64 `json:"relevance"`
	}

	// Optional caller-supplied session attribution for the §5 journal (the
	// MCP server passes it; CLI searches outside a session leave it empty).
	sessionID := r.URL.Query().Get("session_id")

	out := make([]resultJSON, len(results))
	for i, res := range results {
		out[i] = resultJSON{
			URI:        res.Node.URI,
			Category:   res.Node.Category,
			L0Abstract: res.Node.L0Abstract,
			Score:      res.Score,
			Similarity: res.Similarity,
			Relevance:  res.Node.Relevance,
		}
	}

	resp := map[string]any{
		"query":   query,
		"mode":    mode,
		"count":   len(out),
		"results": out,
	}
	if remoteHits := <-remoteCh; remoteHits != nil {
		resp["remote"] = remoteHits
	}

	w.Header().Set("Content-Type", "application/json")
	err = json.NewEncoder(w).Encode(resp)

	// Exposure telemetry AFTER the response write, for results actually
	// returned to the caller — and only those (smart-mode subquery candidates
	// never reach here). Recording before the write let a canceled client
	// inflate the used-given-shown denominator with results nobody saw
	// (Codex round 1, P2). Encode success is the best delivered-proxy this
	// layer has; on write failure, nothing is journaled.
	if err != nil {
		log.Printf("search: response write failed, %d results not journaled as shown: %v", len(out), err)
		return
	}
	for _, res := range results {
		s.events.record("shown", "search", res.Node.URI, sessionID)
	}
}

func (s *Server) handleTimeline(w http.ResponseWriter, r *http.Request) {
	sinceStr := r.URL.Query().Get("since")
	sinceMs := int64(0)
	if sinceStr != "" {
		if n, err := strconv.ParseInt(sinceStr, 10, 64); err == nil {
			sinceMs = n
		}
	}
	if sinceMs == 0 {
		// Default: 90 days
		sinceMs = time.Now().AddDate(0, 0, -90).UnixMilli()
	}

	sessions, err := s.db.GetSessionsSince(sinceMs)
	if err != nil {
		log.Printf("timeline: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}

	type sessionJSON struct {
		Project   string `json:"project"`
		StartedAt int64  `json:"started_at"`
		ToolCount int    `json:"tool_count"`
		Tone      string `json:"tone,omitempty"`
	}

	out := make([]sessionJSON, 0, len(sessions))
	for _, s := range sessions {
		sj := sessionJSON{
			Project:   s.Project,
			StartedAt: s.StartedAt,
			ToolCount: s.ToolCount,
		}
		if s.Tone != nil {
			sj.Tone = *s.Tone
		}
		out = append(out, sj)
	}

	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, out)
}

// handleMetrics returns the read-only Memory Health payload. Decay is computed
// live from timestamps; this endpoint never mutates the store (no DecayAllNodes).
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	m, err := s.db.ComputeMetrics()
	if err != nil {
		log.Printf("metrics: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, m)
}

func (s *Server) handleProfile(w http.ResponseWriter, r *http.Request) {
	relProfile, err := s.db.GetNodeByURI("mem://user/profile/communication")
	if err != nil {
		log.Printf("profile: %v", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}

	profileText := ""
	if relProfile != nil {
		profileText = relProfile.L1Overview
	}

	// Collect user profile + preference nodes
	type nodeJSON struct {
		URI        string  `json:"uri"`
		Category   string  `json:"category"`
		L0Abstract string  `json:"l0_abstract"`
		L1Overview string  `json:"l1_overview,omitempty"`
		Relevance  float64 `json:"relevance"`
	}

	var profileNodes []nodeJSON
	profiles, _ := s.db.FindByCategory("profile")
	for _, n := range profiles {
		if n.URI == "mem://user/profile/communication" {
			continue
		}
		if n.L0Abstract != "" {
			profileNodes = append(profileNodes, nodeJSON{n.URI, n.Category, n.L0Abstract, n.L1Overview, n.Relevance})
		}
	}

	prefs, _ := s.db.FindByCategory("preferences")
	for _, n := range prefs {
		if n.L0Abstract != "" {
			profileNodes = append(profileNodes, nodeJSON{n.URI, n.Category, n.L0Abstract, n.L1Overview, n.Relevance})
		}
	}

	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]any{
		"relational_profile": profileText,
		"nodes":              profileNodes,
	})
}

func (s *Server) handleTree(w http.ResponseWriter, r *http.Request) {
	uri := r.URL.Query().Get("uri")
	includeRetracted := r.URL.Query().Get("include_retracted") == "true"

	type treeNodeJSON struct {
		URI        string `json:"uri"`
		NodeType   string `json:"node_type"`
		Category   string `json:"category"`
		L0Abstract string `json:"l0_abstract,omitempty"`
		L1Overview string `json:"l1_overview,omitempty"`
		Children   int    `json:"children,omitempty"`
		Retracted  bool   `json:"retracted,omitempty"`
		Pinned     bool   `json:"pinned,omitempty"`
	}

	var nodes []treeNodeJSON

	if uri == "" {
		// List roots (dirs are never retracted; no flag needed)
		roots, err := s.db.ListRoots()
		if err != nil {
			log.Printf("tree roots: %v", err)
			jsonError(w, "internal error", http.StatusInternalServerError)
			return
		}
		for _, r := range roots {
			var count int
			if includeRetracted {
				count, _ = s.db.CountChildren(r.URI)
			} else {
				count, _ = s.db.CountLiveChildren(r.URI)
			}
			nodes = append(nodes, treeNodeJSON{
				URI:      r.URI,
				NodeType: r.NodeType,
				Category: r.Category,
				Children: count,
			})
		}
	} else {
		// List children
		var children []store.MemNode
		var err error
		if includeRetracted {
			children, err = s.db.GetChildrenIncludingRetracted(uri)
		} else {
			children, err = s.db.GetChildren(uri)
		}
		if err != nil {
			log.Printf("tree children: %v", err)
			jsonError(w, "internal error", http.StatusInternalServerError)
			return
		}
		for _, c := range children {
			tn := treeNodeJSON{
				URI:       c.URI,
				NodeType:  c.NodeType,
				Category:  c.Category,
				Retracted: c.IsRetracted(),
				Pinned:    c.IsPinned(),
			}
			// Suppress content fields on retracted nodes — same absence-not-empty
			// principle as handleGetMemory.
			if !c.IsRetracted() {
				tn.L0Abstract = c.L0Abstract
				tn.L1Overview = c.L1Overview
			}
			if c.NodeType == "dir" {
				var count int
				if includeRetracted {
					count, _ = s.db.CountChildren(c.URI)
				} else {
					count, _ = s.db.CountLiveChildren(c.URI)
				}
				tn.Children = count
			}
			nodes = append(nodes, tn)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	encodeJSON(w, map[string]any{
		"uri":   uri,
		"nodes": nodes,
	})
}
