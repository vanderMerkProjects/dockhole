package docker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newTestClient(t *testing.T, h http.HandlerFunc) *Client {
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := New("tcp://" + strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestListAndInspect(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/containers/json":
			if r.URL.Query().Get("all") != "1" {
				t.Errorf("list must include stopped containers")
			}
			_, _ = w.Write([]byte(`[{"Id":"abc","Names":["/web"],"Labels":{"dockhole.enable":"true"},"State":"running"}]`))
		case "/containers/abc/json":
			_, _ = w.Write([]byte(`{"Id":"abc","Name":"/web","State":{"Status":"exited"},"Config":{"Labels":{"k":"v"}}}`))
		default:
			w.WriteHeader(404)
			_, _ = w.Write([]byte(`{"message":"No such container"}`))
		}
	})
	ctx := context.Background()
	list, err := c.List(ctx)
	if err != nil || len(list) != 1 || list[0].Name != "web" || !list[0].Up() || list[0].Labels["dockhole.enable"] != "true" {
		t.Fatalf("List = %+v, %v", list, err)
	}
	got, err := c.Inspect(ctx, "abc")
	if err != nil || got.Name != "web" || got.Up() || got.Labels["k"] != "v" {
		t.Fatalf("Inspect = %+v, %v", got, err)
	}
	if _, err := c.Inspect(ctx, "gone"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Inspect(gone) err = %v", err)
	}
}

func TestEvents(t *testing.T) {
	var query string
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.RawQuery
		enc := json.NewEncoder(w)
		_ = enc.Encode(map[string]any{"Type": "container", "Action": "start", "Actor": map[string]any{"ID": "abc"}, "timeNano": 1700000000123456789})
		_ = enc.Encode(map[string]any{"Type": "network", "Action": "connect", "Actor": map[string]any{"ID": "net"}})
		_ = enc.Encode(map[string]any{"Type": "container", "Action": "destroy", "Actor": map[string]any{"ID": "abc"}, "timeNano": 1700000001000000000})
	})
	var got []Event
	err := c.Events(context.Background(), 1700000000000000005, func(e Event) { got = append(got, e) })
	if err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("err = %v, want stream closed", err)
	}
	if len(got) != 2 || got[0].Action != "start" || got[1].Action != "destroy" || got[0].ID != "abc" {
		t.Fatalf("events = %+v", got)
	}
	if !strings.Contains(query, "since=1700000000.000000005") || !strings.Contains(query, "filters=") {
		t.Fatalf("query = %s", query)
	}
}

func TestEventsStopsOnCancel(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := c.Events(ctx, 0, func(Event) {}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

func TestNewRejectsUnknownScheme(t *testing.T) {
	if _, err := New("npipe:////./pipe/docker_engine"); err == nil {
		t.Fatal("want an error")
	}
}
