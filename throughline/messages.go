package throughline

import (
	"errors"
	"fmt"
	"time"
)

// Message is every request and response body. Decode calls Validate, so a
// message that crosses the wire has already passed it.
type Message interface {
	Validate() error
}

// RegisterRequest trades the enrollment token for a host API token.
type RegisterRequest struct {
	HostID   string `json:"host_id"`
	Hostname string `json:"hostname"`
}

func (r RegisterRequest) Validate() error {
	if !uuidPattern.MatchString(r.HostID) {
		return fmt.Errorf("invalid host_id %q", r.HostID)
	}
	return validHostname(r.Hostname)
}

// RegisterResponse carries the host API token. It replaces any earlier token
// for the same host_id.
type RegisterResponse struct {
	APIToken string `json:"api_token"`
}

func (r RegisterResponse) Validate() error {
	if r.APIToken == "" {
		return errors.New("empty api_token")
	}
	return nil
}

// Manifest maps each live memory URI on the sending host to its ContentHash.
// Retracted and deleted memories are absent.
type Manifest map[string]string

func (m Manifest) Validate() error {
	for uri, hash := range m {
		if err := validLocalURI(uri); err != nil {
			return err
		}
		if !hashPattern.MatchString(hash) {
			return fmt.Errorf("invalid hash %q for %s", hash, uri)
		}
	}
	return nil
}

// ManifestResponse names the URIs whose bodies the server needs and the URIs
// it dropped from the mirror because the manifest no longer lists them.
type ManifestResponse struct {
	Need    []string `json:"need"`
	Dropped []string `json:"dropped"`
}

func (r ManifestResponse) Validate() error {
	for _, uris := range [][]string{r.Need, r.Dropped} {
		for _, uri := range uris {
			if err := validLocalURI(uri); err != nil {
				return err
			}
		}
	}
	return nil
}

// Memory is one live memory as its host holds it. URI is the host's local
// URI; SourceSession is empty when the memory names no session.
type Memory struct {
	URI           string    `json:"uri"`
	Category      string    `json:"category"`
	L0            string    `json:"l0"`
	L1            string    `json:"l1"`
	L2            string    `json:"l2"`
	SourceSession string    `json:"source_session"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func (m Memory) Validate() error {
	if err := validLocalURI(m.URI); err != nil {
		return err
	}
	return m.validContent()
}

func (m Memory) validContent() error {
	if m.Category == "" {
		return fmt.Errorf("empty category for %s", m.URI)
	}
	if m.SourceSession != "" && !ValidSessionID(m.SourceSession) {
		return fmt.Errorf("invalid source_session %q for %s", m.SourceSession, m.URI)
	}
	return nil
}

// MemoryBatch is the body of PUT /v1/memories.
type MemoryBatch struct {
	Memories []Memory `json:"memories"`
}

func (b MemoryBatch) Validate() error {
	for _, m := range b.Memories {
		if err := m.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// Host is a registered host as other hosts see it.
type Host struct {
	Hostname string    `json:"hostname"`
	LastSeen time.Time `json:"last_seen"`
}

// RemoteMemory is another host's memory, returned by GET /v1/memory. Its URI
// is host-qualified.
type RemoteMemory struct {
	Host
	HostID string `json:"host_id"`
	Memory
}

func (m RemoteMemory) Validate() error {
	if _, _, err := ParseQualifiedURI(m.URI); err != nil {
		return err
	}
	if !uuidPattern.MatchString(m.HostID) {
		return fmt.Errorf("invalid host_id %q", m.HostID)
	}
	return m.validContent()
}

// TranscriptManifest maps each session_id whose transcript the sending host
// holds to the file's size in bytes.
type TranscriptManifest map[string]int64

func (m TranscriptManifest) Validate() error {
	for id, size := range m {
		if !ValidSessionID(id) {
			return fmt.Errorf("invalid session_id %q", id)
		}
		if size < 0 {
			return fmt.Errorf("negative size for %s", id)
		}
	}
	return nil
}

// TranscriptManifestResponse names the transcripts the host should upload:
// ones the server lacks, and ones this host uploaded first whose size changed.
type TranscriptManifestResponse struct {
	Need []string `json:"need"`
}

func (r TranscriptManifestResponse) Validate() error {
	for _, id := range r.Need {
		if !ValidSessionID(id) {
			return fmt.Errorf("invalid session_id %q", id)
		}
	}
	return nil
}

// HostsResponse lists every registered host except the caller.
type HostsResponse struct {
	Hosts []Host `json:"hosts"`
}

func (r HostsResponse) Validate() error { return validHosts(r.Hosts) }

// SearchRequest searches every mirror except the caller's. Limit 0 lets the
// server choose.
type SearchRequest struct {
	Query string `json:"query"`
	Limit int    `json:"limit"`
}

func (r SearchRequest) Validate() error {
	if r.Query == "" {
		return errors.New("empty query")
	}
	if r.Limit < 0 {
		return fmt.Errorf("negative limit %d", r.Limit)
	}
	return nil
}

// SearchResponse lists the hosts searched and the hits, best first.
type SearchResponse struct {
	Hosts []Host `json:"hosts"`
	Hits  []Hit  `json:"hits"`
}

func (r SearchResponse) Validate() error {
	if err := validHosts(r.Hosts); err != nil {
		return err
	}
	for _, h := range r.Hits {
		if err := h.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// Hit is one search result from another host's mirror. URI is host-qualified.
type Hit struct {
	HostID        string    `json:"host_id"`
	Hostname      string    `json:"hostname"`
	LastSeen      time.Time `json:"last_seen"`
	URI           string    `json:"uri"`
	Category      string    `json:"category"`
	L0            string    `json:"l0"`
	Score         float64   `json:"score"`
	SourceSession string    `json:"source_session"`
}

func (h Hit) Validate() error {
	if !uuidPattern.MatchString(h.HostID) {
		return fmt.Errorf("invalid host_id %q", h.HostID)
	}
	if err := validHostname(h.Hostname); err != nil {
		return err
	}
	if _, _, err := ParseQualifiedURI(h.URI); err != nil {
		return err
	}
	if h.SourceSession != "" && !ValidSessionID(h.SourceSession) {
		return fmt.Errorf("invalid source_session %q for %s", h.SourceSession, h.URI)
	}
	return nil
}

// ErrorResponse is the body of every non-2xx response except 413, which a
// server may send before reading the request.
type ErrorResponse struct {
	Error string `json:"error"`
}

func (r ErrorResponse) Validate() error { return nil }

func validHosts(hosts []Host) error {
	for _, h := range hosts {
		if err := validHostname(h.Hostname); err != nil {
			return err
		}
	}
	return nil
}
