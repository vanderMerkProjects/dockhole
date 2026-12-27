// Package pihole talks to the Pi-hole v6 REST API.
//
// Authentication: POST /api/auth with the (app) password returns a session id,
// sent as X-FTL-SID on later requests. The session is reused and renewed on
// 401, and ended on shutdown, because Pi-hole allows only a few concurrent
// sessions (webserver.api.max_sessions).
//
// Local DNS records live in two config arrays, dns.hosts and
// dns.cnameRecords. They are edited one item at a time with
// PUT/DELETE /api/config/<array>/<item>, so dockhole never rewrites entries
// it does not own.
package pihole

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Client is a Pi-hole API client. It is safe for concurrent use.
type Client struct {
	base     string // ".../api"
	password string
	http     *http.Client

	mu  sync.Mutex
	sid string
}

// New returns a client for the Pi-hole at baseURL (without /api).
func New(baseURL, password string, insecureTLS bool, timeout time.Duration) *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if insecureTLS {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // opt-in via PIHOLE_INSECURE_TLS
	}
	return &Client{
		base:     strings.TrimRight(baseURL, "/") + "/api",
		password: password,
		http:     &http.Client{Transport: tr, Timeout: timeout},
	}
}

// APIError is an error response from Pi-hole.
type APIError struct {
	Status  int
	Key     string
	Message string
	Hint    string
}

func (e *APIError) Error() string {
	msg := fmt.Sprintf("pihole: HTTP %d", e.Status)
	if e.Message != "" {
		msg += ": " + e.Message
	}
	if e.Hint != "" {
		msg += " (" + e.Hint + ")"
	}
	return msg
}

func (e *APIError) alreadyPresent() bool {
	return strings.Contains(strings.ToLower(e.Message+" "+e.Hint), "already present")
}

// Records reads both local DNS arrays.
func (c *Client) Records(ctx context.Context) (*Records, error) {
	hosts, err := c.array(ctx, Hosts, "hosts")
	if err != nil {
		return nil, err
	}
	cnames, err := c.array(ctx, CNAMEs, "cnameRecords")
	if err != nil {
		return nil, err
	}
	return NewRecords(hosts, cnames), nil
}

// array reads GET /config/dns/<name>, which answers {"config":{"dns":{"<name>":[...]}}}.
func (c *Client) array(ctx context.Context, kind Kind, name string) ([]string, error) {
	body, err := c.do(ctx, http.MethodGet, "/config/"+string(kind), nil)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Config struct {
			DNS map[string]json.RawMessage `json:"dns"`
		} `json:"config"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("pihole: reading %s: %w", kind, err)
	}
	raw, ok := resp.Config.DNS[name]
	if !ok {
		// Never treat a missing list as empty: that would look like every
		// record had been deleted.
		return nil, fmt.Errorf("pihole: response has no dns.%s list", name)
	}
	var items []string
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("pihole: dns.%s is not a list of strings: %w", name, err)
	}
	return items, nil
}

// Add adds an entry. An entry that is already present counts as success.
func (c *Client) Add(ctx context.Context, e Entry) error {
	_, err := c.do(ctx, http.MethodPut, "/config/"+string(e.Kind)+"/"+escape(e.Raw), nil)
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.alreadyPresent() {
		return nil
	}
	return err
}

// Delete removes an entry. An entry that is already gone counts as success.
func (c *Client) Delete(ctx context.Context, e Entry) error {
	_, err := c.do(ctx, http.MethodDelete, "/config/"+string(e.Kind)+"/"+escape(e.Raw), nil)
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.Status == http.StatusNotFound {
		return nil
	}
	return err
}

// Logout ends the session. Errors are ignored: the session expires anyway.
func (c *Client) Logout(ctx context.Context) {
	c.mu.Lock()
	sid := c.sid
	c.sid = ""
	c.mu.Unlock()
	if sid == "" {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.base+"/auth", nil)
	if err != nil {
		return
	}
	req.Header.Set("X-FTL-SID", sid)
	if resp, err := c.http.Do(req); err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
}

func (c *Client) do(ctx context.Context, method, path string, body any) ([]byte, error) {
	sid, err := c.session(ctx, "")
	if err != nil {
		return nil, err
	}
	status, data, err := c.send(ctx, method, path, body, sid)
	if err == nil && status == http.StatusUnauthorized {
		// Session expired or was ended elsewhere: log in again once.
		if sid, err = c.session(ctx, sid); err != nil {
			return nil, err
		}
		status, data, err = c.send(ctx, method, path, body, sid)
	}
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 {
		return nil, apiError(status, data)
	}
	return data, nil
}

func (c *Client) send(ctx context.Context, method, path string, body any, sid string) (int, []byte, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if sid != "" {
		req.Header.Set("X-FTL-SID", sid)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("pihole: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return 0, nil, fmt.Errorf("pihole: %s %s: %w", method, path, err)
	}
	return resp.StatusCode, data, nil
}

// session returns the current session id, logging in when there is none or
// when rejected is the current one.
func (c *Client) session(ctx context.Context, rejected string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sid != "" && c.sid != rejected {
		return c.sid, nil
	}
	c.sid = ""
	status, data, err := c.send(ctx, http.MethodPost, "/auth", map[string]string{"password": c.password}, "")
	if err != nil {
		return "", err
	}
	var resp struct {
		Session struct {
			Valid   bool    `json:"valid"`
			SID     *string `json:"sid"`
			Message string  `json:"message"`
		} `json:"session"`
	}
	_ = json.Unmarshal(data, &resp)
	if status < 200 || status > 299 || !resp.Session.Valid {
		e := apiError(status, data)
		if e.Message == "" {
			e.Message = resp.Session.Message
		}
		return "", fmt.Errorf("pihole: login failed: %w", e)
	}
	if resp.Session.SID != nil {
		c.sid = *resp.Session.SID
	}
	return c.sid, nil
}

func apiError(status int, data []byte) *APIError {
	var resp struct {
		Error struct {
			Key     string  `json:"key"`
			Message string  `json:"message"`
			Hint    *string `json:"hint"`
		} `json:"error"`
	}
	e := &APIError{Status: status}
	if json.Unmarshal(data, &resp) == nil {
		e.Key, e.Message = resp.Error.Key, resp.Error.Message
		if resp.Error.Hint != nil {
			e.Hint = *resp.Error.Hint
		}
	}
	return e
}

// escape percent-encodes a path segment like JavaScript's encodeURIComponent,
// which is what Pi-hole's own web interface sends.
func escape(s string) string {
	const keep = "-_.!~*'()"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || strings.IndexByte(keep, ch) >= 0 {
			b.WriteByte(ch)
		} else {
			fmt.Fprintf(&b, "%%%02X", ch)
		}
	}
	return b.String()
}
