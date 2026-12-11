package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"time"

	"github.com/lazypower/continuity/internal/config"
	"github.com/lazypower/continuity/internal/store"
	"github.com/lazypower/continuity/throughline"
)

// ReconcileInterval is how often serve reconciles without a trigger.
const ReconcileInterval = 15 * time.Minute

// batchBudget keeps a memory batch well under the server's limit, allowing
// for JSON escaping growing the text.
const batchBudget = throughline.MaxMemoryBatchBytes / 2

// Settings returns the current [throughline] section. Serve reads config.toml
// through it on every use, so register and unregister take effect without a
// restart.
type Settings func() config.ThroughlineConfig

// LoadSettings reads [throughline] from the default config.toml.
func LoadSettings() config.ThroughlineConfig {
	cfg, err := config.Load()
	if err != nil {
		return config.ThroughlineConfig{}
	}
	return cfg.Throughline
}

// Leaves is the slice of the store reconcile reads.
type Leaves interface {
	ListLeaves() ([]store.MemNode, error)
}

// Report is what one reconcile did.
type Report struct {
	Memories          int `json:"memories"`           // live memories in the manifest
	Pushed            int `json:"pushed"`             // bodies sent
	Dropped           int `json:"dropped"`            // memories throughline removed from this host's mirror
	Skipped           int `json:"skipped"`            // memories the contract rejects, never sent
	TranscriptsQueued int `json:"transcripts_queued"` // transcripts throughline asked for
}

// Status is the last reconcile's outcome, for the health panel.
type Status struct {
	Registered          bool      `json:"registered"`
	URL                 string    `json:"url,omitempty"`
	LastReconcile       time.Time `json:"last_reconcile,omitzero"`
	Memories            int       `json:"memories"`
	Pushed              int       `json:"pushed"`
	Dropped             int       `json:"dropped"`
	TranscriptsPending  int       `json:"transcripts_pending"`  // asked for by throughline, not yet uploaded
	TranscriptsUploaded int       `json:"transcripts_uploaded"` // since serve started
	LastError           string    `json:"last_error,omitempty"`
}

// Syncer pushes this host's state to throughline: on Trigger, on a timer,
// and on demand through Reconcile.
type Syncer struct {
	leaves      Leaves
	settings    Settings
	projectsDir string

	running sync.Mutex // one reconcile at a time
	wake    chan struct{}

	mu     sync.Mutex
	status Status
}

// NewSyncer returns a syncer reading memories from leaves and transcripts
// from projectsDir.
func NewSyncer(leaves Leaves, settings Settings, projectsDir string) *Syncer {
	return &Syncer{leaves: leaves, settings: settings, projectsDir: projectsDir, wake: make(chan struct{}, 1)}
}

// Client returns a client for the configured server, or nil when this host
// is not registered.
func (s *Syncer) Client() *Client {
	t := s.settings()
	if !t.Registered() {
		return nil
	}
	return New(t.URL, t.Token)
}

// Trigger asks the loop to reconcile soon. It never blocks.
func (s *Syncer) Trigger() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Run reconciles on start, on every Trigger, and every interval, until ctx
// ends. Each pass uploads the transcripts throughline asks for.
func (s *Syncer) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := s.Reconcile(ctx, true); err != nil && !errors.Is(err, errNotRegistered) {
			if errors.Is(err, ErrUnauthorized) {
				log.Printf("throughline: token rejected; run `continuity register throughline <url> <enrollment-token>` again")
			} else {
				log.Printf("throughline: reconcile: %v", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-s.wake:
		}
	}
}

var errNotRegistered = errors.New("not registered with throughline")

// Reconcile sends the manifest, pushes the bodies throughline needs, and
// sends the transcript manifest. With upload set it then uploads the
// transcripts throughline asked for; register leaves that to the loop so it
// can report at once.
func (s *Syncer) Reconcile(ctx context.Context, upload bool) (Report, error) {
	s.running.Lock()
	defer s.running.Unlock()

	t := s.settings()
	if !t.Registered() {
		s.setStatus(func(st *Status) { *st = Status{} })
		return Report{}, errNotRegistered
	}
	client := New(t.URL, t.Token)
	report, need, err := s.reconcile(ctx, client)
	s.setStatus(func(st *Status) {
		st.Registered, st.URL = true, t.URL
		st.LastReconcile = time.Now()
		st.Memories, st.Pushed, st.Dropped = report.Memories, report.Pushed, report.Dropped
		st.TranscriptsPending = report.TranscriptsQueued
		st.LastError = errString(err)
	})
	if err != nil || !upload {
		return report, err
	}

	uploaded, err := s.upload(ctx, client, need)
	s.setStatus(func(st *Status) {
		st.TranscriptsUploaded += uploaded
		st.TranscriptsPending = len(need) - uploaded
		st.LastError = errString(err)
	})
	return report, err
}

func (s *Syncer) reconcile(ctx context.Context, client *Client) (Report, []string, error) {
	var report Report
	leaves, err := s.leaves.ListLeaves()
	if err != nil {
		return report, nil, fmt.Errorf("list memories: %w", err)
	}
	manifest := throughline.Manifest{}
	byURI := map[string]throughline.Memory{}
	for _, n := range leaves {
		m := toWire(n)
		if m.Validate() != nil {
			report.Skipped++
			continue
		}
		manifest[m.URI] = m.ContentHash()
		byURI[m.URI] = m
	}
	report.Memories = len(manifest)

	resp, err := client.Manifest(ctx, manifest)
	if err != nil {
		return report, nil, err
	}
	report.Dropped = len(resp.Dropped)

	var batch throughline.MemoryBatch
	size := 0
	flush := func() error {
		if len(batch.Memories) == 0 {
			return nil
		}
		if err := client.PutMemories(ctx, batch); err != nil {
			return err
		}
		report.Pushed += len(batch.Memories)
		batch, size = throughline.MemoryBatch{}, 0
		return nil
	}
	for _, uri := range resp.Need {
		m, ok := byURI[uri]
		if !ok {
			continue
		}
		cost := 2*(len(m.URI)+len(m.Category)+len(m.L0)+len(m.L1)+len(m.L2)) + 512
		if size+cost > batchBudget {
			if err := flush(); err != nil {
				return report, nil, err
			}
		}
		batch.Memories = append(batch.Memories, m)
		size += cost
	}
	if err := flush(); err != nil {
		return report, nil, err
	}

	sizes, _, err := Transcripts(s.projectsDir)
	if err != nil {
		return report, nil, fmt.Errorf("list transcripts: %w", err)
	}
	// The server refuses anything over its limit, so never offer it.
	for id, size := range sizes {
		if size > throughline.MaxTranscriptBytes {
			delete(sizes, id)
		}
	}
	need, err := client.TranscriptManifest(ctx, sizes)
	if err != nil {
		return report, nil, err
	}
	report.TranscriptsQueued = len(need)
	return report, need, nil
}

var errTooLarge = errors.New("transcript over the server's limit")

// upload sends each needed transcript and returns how many it sent. It sends
// exactly the size it measured, so a transcript still being written uploads
// its current prefix and the next reconcile sends the rest.
func (s *Syncer) upload(ctx context.Context, client *Client, need []string) (int, error) {
	uploaded := 0
	for _, id := range need {
		path := FindTranscript(s.projectsDir, id)
		if path == "" {
			continue
		}
		err := func() error {
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			defer f.Close()
			info, err := f.Stat()
			if err != nil {
				return err
			}
			// It grew past the limit after the manifest went out.
			if info.Size() > throughline.MaxTranscriptBytes {
				return errTooLarge
			}
			return client.PutTranscript(ctx, id, io.LimitReader(f, info.Size()), info.Size())
		}()
		if errors.Is(err, errTooLarge) {
			continue
		}
		if err != nil {
			return uploaded, fmt.Errorf("upload transcript %s: %w", id, err)
		}
		uploaded++
	}
	return uploaded, nil
}

// toWire converts a stored leaf to the contract's memory. A source session
// that is not a session id (older memories, CLI writes) is sent as empty.
func toWire(n store.MemNode) throughline.Memory {
	session := n.SourceSession
	if !throughline.ValidSessionID(session) {
		session = ""
	}
	return throughline.Memory{
		URI:           n.URI,
		Category:      n.Category,
		L0:            n.L0Abstract,
		L1:            n.L1Overview,
		L2:            n.L2Content,
		SourceSession: session,
		UpdatedAt:     time.UnixMilli(n.UpdatedAt).UTC(),
	}
}

// Status returns the last reconcile's outcome.
func (s *Syncer) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

func (s *Syncer) setStatus(f func(*Status)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(&s.status)
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
