// Package docker is a minimal read-only client for the Docker Engine API:
// list containers, inspect one, and follow container events. It needs no
// write access, so it also works behind a socket proxy that allows only
// CONTAINERS and EVENTS.
package docker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Container is what dockhole needs to know about a container.
type Container struct {
	ID     string
	Name   string
	Labels map[string]string
	State  string // created, running, paused, restarting, removing, exited, dead
}

// Up reports whether the container is running (or paused or restarting).
func (c Container) Up() bool {
	switch c.State {
	case "running", "paused", "restarting":
		return true
	}
	return false
}

// Event is a container lifecycle event.
type Event struct {
	ID       string
	Action   string
	TimeNano int64
}

// ErrNotFound is returned by Inspect for a container that no longer exists.
var ErrNotFound = errors.New("docker: no such container")

// Client talks to one Docker daemon.
type Client struct {
	base string
	http *http.Client // requests with a timeout
	long *http.Client // the event stream, no timeout
}

// New returns a client for a DOCKER_HOST value: unix:///path or tcp://host:port.
func New(host string) (*Client, error) {
	tr := &http.Transport{MaxIdleConns: 4, IdleConnTimeout: 90 * time.Second}
	base := ""
	switch {
	case strings.HasPrefix(host, "unix://"):
		path := strings.TrimPrefix(host, "unix://")
		tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", path)
		}
		base = "http://docker"
	case strings.HasPrefix(host, "tcp://"):
		base = "http://" + strings.TrimPrefix(host, "tcp://")
	default:
		return nil, fmt.Errorf("docker: unsupported DOCKER_HOST %q", host)
	}
	return &Client{
		base: strings.TrimRight(base, "/"),
		http: &http.Client{Transport: tr, Timeout: 30 * time.Second},
		long: &http.Client{Transport: tr},
	}, nil
}

// Ping checks that the daemon answers.
func (c *Client) Ping(ctx context.Context) error {
	_, err := c.get(ctx, "/_ping")
	return err
}

// List returns all containers, stopped ones included.
func (c *Client) List(ctx context.Context) ([]Container, error) {
	data, err := c.get(ctx, "/containers/json?all=1")
	if err != nil {
		return nil, err
	}
	var raw []struct {
		ID     string            `json:"Id"`
		Names  []string          `json:"Names"`
		Labels map[string]string `json:"Labels"`
		State  string            `json:"State"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("docker: reading container list: %w", err)
	}
	out := make([]Container, 0, len(raw))
	for _, r := range raw {
		name := ""
		if len(r.Names) > 0 {
			name = strings.TrimPrefix(r.Names[0], "/")
		}
		out = append(out, Container{ID: r.ID, Name: name, Labels: r.Labels, State: r.State})
	}
	return out, nil
}

// Inspect returns one container, or ErrNotFound.
func (c *Client) Inspect(ctx context.Context, id string) (Container, error) {
	data, err := c.get(ctx, "/containers/"+url.PathEscape(id)+"/json")
	if err != nil {
		return Container{}, err
	}
	var raw struct {
		ID    string `json:"Id"`
		Name  string `json:"Name"`
		State struct {
			Status string `json:"Status"`
		} `json:"State"`
		Config struct {
			Labels map[string]string `json:"Labels"`
		} `json:"Config"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return Container{}, fmt.Errorf("docker: reading container %s: %w", id, err)
	}
	return Container{
		ID:     raw.ID,
		Name:   strings.TrimPrefix(raw.Name, "/"),
		Labels: raw.Config.Labels,
		State:  raw.State.Status,
	}, nil
}

// Events streams container start, die and destroy events until ctx ends or
// the connection drops. since (unix nanoseconds, 0 = now) replays events
// missed while reconnecting. The returned error is never nil.
func (c *Client) Events(ctx context.Context, since int64, fn func(Event)) error {
	filters, _ := json.Marshal(map[string][]string{
		"type":  {"container"},
		"event": {"start", "die", "destroy"},
	})
	q := url.Values{"filters": {string(filters)}}
	if since > 0 {
		q.Set("since", strconv.FormatInt(since/int64(time.Second), 10)+"."+fmt.Sprintf("%09d", since%int64(time.Second)))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/events?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	resp, err := c.long.Do(req)
	if err != nil {
		return fmt.Errorf("docker: events: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return statusError(resp)
	}
	dec := json.NewDecoder(bufio.NewReader(resp.Body))
	for {
		var raw struct {
			Type   string `json:"Type"`
			Action string `json:"Action"`
			Actor  struct {
				ID string `json:"ID"`
			} `json:"Actor"`
			TimeNano int64 `json:"timeNano"`
		}
		if err := dec.Decode(&raw); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, io.EOF) {
				return errors.New("docker: event stream closed")
			}
			return fmt.Errorf("docker: event stream: %w", err)
		}
		if raw.Type != "container" || raw.Actor.ID == "" {
			continue
		}
		fn(Event{ID: raw.Actor.ID, Action: raw.Action, TimeNano: raw.TimeNano})
	}
}

func (c *Client) get(ctx context.Context, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("docker: GET %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound && strings.HasPrefix(path, "/containers/") {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, statusError(resp)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 64<<20))
}

func statusError(resp *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var e struct {
		Message string `json:"message"`
	}
	msg := strings.TrimSpace(string(b))
	if json.Unmarshal(b, &e) == nil && e.Message != "" {
		msg = e.Message
	}
	return fmt.Errorf("docker: %s %s: HTTP %d: %s", resp.Request.Method, resp.Request.URL.Path, resp.StatusCode, msg)
}
