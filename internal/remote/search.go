package remote

import (
	"fmt"
	"strings"
	"time"

	"github.com/lazypower/continuity/throughline"
)

// SearchHit is one remote hit in /api/search's response.
type SearchHit struct {
	URI           string    `json:"uri"`
	HostID        string    `json:"host_id"`
	Hostname      string    `json:"hostname"`
	LastSeen      time.Time `json:"last_seen"`
	Category      string    `json:"category"`
	L0Abstract    string    `json:"l0_abstract"`
	Score         float64   `json:"score"`
	SourceSession string    `json:"source_session,omitempty"`
}

// SearchSection is the "remote" key of /api/search's response, present only
// when this host is registered and the caller did not ask for local_only.
// Status is "ok", "unreachable", "unauthorized", or "error"; anything but
// "ok" means other hosts were not searched, not that they hold nothing.
type SearchSection struct {
	Status  string             `json:"status"`
	Error   string             `json:"error,omitempty"`
	Hosts   []throughline.Host `json:"hosts"`
	Results []SearchHit        `json:"results"`
}

// Header is the line that introduces remote hits, or says why there are none.
func (s SearchSection) Header(now time.Time) string {
	switch s.Status {
	case "ok":
	case "unauthorized":
		return "throughline rejected this host's token: other hosts were not searched. Run `continuity register throughline <url> <enrollment-token>` again."
	case "unreachable":
		return "throughline unreachable: other hosts were not searched."
	default:
		return "throughline error: other hosts were not searched (" + s.Error + ")."
	}
	if len(s.Hosts) == 0 {
		return "No other hosts registered with throughline."
	}
	hosts := make([]string, len(s.Hosts))
	for i, h := range s.Hosts {
		hosts[i] = fmt.Sprintf("%s (seen %s)", h.Hostname, Ago(now, h.LastSeen))
	}
	noun := "results"
	if len(s.Results) == 1 {
		noun = "result"
	}
	return fmt.Sprintf("%d remote %s from %s; other hosts' views, read-only", len(s.Results), noun, strings.Join(hosts, ", "))
}

// Line renders one remote hit: score, host with last-seen, and URI.
func (h SearchHit) Line(now time.Time) string {
	return fmt.Sprintf("[%.3f] %s (seen %s) %s", h.Score, h.Hostname, Ago(now, h.LastSeen), h.URI)
}

// Ago renders how long before now t was, coarsely: "just now", "5m ago",
// "2h ago", "3d ago".
func Ago(now, t time.Time) string {
	d := now.Sub(t)
	switch {
	case t.IsZero():
		return "never"
	case d < time.Minute:
		return "just now"
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd ago", int(d.Hours()/24))
	}
}
