// Package remote is continuity's side of throughline: the HTTP client for the
// contract in github.com/lazypower/continuity/throughline, the reconcile loop
// that pushes this host's live memories and transcripts, and the lookup that
// finds a transcript on disk or fetches throughline's copy.
//
// Nothing here runs unless config.toml has a [throughline] section. Reconcile
// and uploads run only inside `continuity serve`, never in a hook.
package remote

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lazypower/continuity/throughline"
)

var (
	// ErrUnauthorized means throughline rejected this host's token. The host
	// should run `continuity register throughline` again.
	ErrUnauthorized = errors.New("throughline rejected this host's token")
	// ErrUnreachable means throughline could not be asked at all.
	ErrUnreachable = errors.New("throughline unreachable")
)

// Client calls one throughline server with one token.
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

// New returns a client for the server at baseURL authenticating with token.
// Callers bound each call with its context; the client's own timeout only
// caps a transcript transfer.
func New(baseURL, token string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		http:    &http.Client{Timeout: 10 * time.Minute},
	}
}

// Register trades an enrollment token for this host's API token.
func Register(ctx context.Context, baseURL, enrollmentToken, hostID, hostname string) (string, error) {
	var resp throughline.RegisterResponse
	err := New(baseURL, enrollmentToken).call(ctx, http.MethodPost, throughline.PathRegister,
		throughline.RegisterRequest{HostID: hostID, Hostname: hostname}, &resp)
	return resp.APIToken, err
}

// Search searches every other host's mirror.
func (c *Client) Search(ctx context.Context, query string, limit int) (throughline.SearchResponse, error) {
	var resp throughline.SearchResponse
	err := c.call(ctx, http.MethodPost, throughline.PathSearch, throughline.SearchRequest{Query: query, Limit: limit}, &resp)
	return resp, err
}

// Show fetches one memory by host-qualified URI.
func (c *Client) Show(ctx context.Context, uri string) (throughline.RemoteMemory, error) {
	var resp throughline.RemoteMemory
	err := c.call(ctx, http.MethodGet, throughline.PathMemory+"?uri="+url.QueryEscape(uri), nil, &resp)
	return resp, err
}

// Hosts lists every other registered host.
func (c *Client) Hosts(ctx context.Context) ([]throughline.Host, error) {
	var resp throughline.HostsResponse
	err := c.call(ctx, http.MethodGet, throughline.PathHosts, nil, &resp)
	return resp.Hosts, err
}

// Manifest sends this host's manifest and returns what the server needs.
func (c *Client) Manifest(ctx context.Context, m throughline.Manifest) (throughline.ManifestResponse, error) {
	var resp throughline.ManifestResponse
	err := c.call(ctx, http.MethodPost, throughline.PathManifest, m, &resp)
	return resp, err
}

// PutMemories sends memory bodies the server asked for.
func (c *Client) PutMemories(ctx context.Context, batch throughline.MemoryBatch) error {
	return c.call(ctx, http.MethodPut, throughline.PathMemories, batch, nil)
}

// TranscriptManifest sends this host's transcript sizes and returns the
// session ids to upload.
func (c *Client) TranscriptManifest(ctx context.Context, m throughline.TranscriptManifest) ([]string, error) {
	var resp throughline.TranscriptManifestResponse
	err := c.call(ctx, http.MethodPost, throughline.PathTranscriptManifest, m, &resp)
	return resp.Need, err
}

// PutTranscript uploads one transcript.
func (c *Client) PutTranscript(ctx context.Context, sessionID string, body io.Reader, size int64) error {
	if !throughline.ValidSessionID(sessionID) {
		return fmt.Errorf("invalid session_id %q", sessionID)
	}
	req, err := c.request(ctx, http.MethodPut, throughline.PathTranscripts+sessionID, body)
	if err != nil {
		return err
	}
	req.ContentLength = size
	return c.do(req, nil)
}

// GetTranscript streams one transcript into w.
func (c *Client) GetTranscript(ctx context.Context, sessionID string, w io.Writer) error {
	if !throughline.ValidSessionID(sessionID) {
		return fmt.Errorf("invalid session_id %q", sessionID)
	}
	req, err := c.request(ctx, http.MethodGet, throughline.PathTranscripts+sessionID, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	defer resp.Body.Close()
	if err := statusError(resp); err != nil {
		return err
	}
	_, err = io.Copy(w, resp.Body)
	return err
}

func (c *Client) call(ctx context.Context, method, path string, in, out throughline.Message) error {
	var body io.Reader
	if in != nil {
		var buf bytes.Buffer
		if err := throughline.Encode(&buf, in); err != nil {
			return err
		}
		body = &buf
	}
	req, err := c.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	return c.do(req, out)
}

func (c *Client) request(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

func (c *Client) do(req *http.Request, out throughline.Message) error {
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	defer resp.Body.Close()
	if err := statusError(resp); err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	return throughline.Decode(resp.Body, out)
}

// statusError turns a non-2xx response into an error, using the contract's
// error body when there is one.
func statusError(resp *http.Response) error {
	if resp.StatusCode/100 == 2 {
		return nil
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return ErrUnauthorized
	}
	var e throughline.ErrorResponse
	if err := throughline.Decode(io.LimitReader(resp.Body, 64<<10), &e); err == nil && e.Error != "" {
		return fmt.Errorf("throughline: %s (%d)", e.Error, resp.StatusCode)
	}
	return fmt.Errorf("throughline: status %d", resp.StatusCode)
}
