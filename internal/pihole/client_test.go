package pihole

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeServer imitates the parts of the Pi-hole v6 API dockhole uses.
type fakeServer struct {
	mu       sync.Mutex
	password string
	sessions map[string]bool
	logins   int
	hosts    []string
	cnames   []string
	paths    []string // raw request paths seen
	logouts  int
}

func (f *fakeServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.paths = append(f.paths, r.Method+" "+r.URL.EscapedPath())
		write := func(status int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(v)
		}
		if r.URL.Path == "/api/auth" {
			switch r.Method {
			case http.MethodPost:
				var body struct{ Password string }
				_ = json.NewDecoder(r.Body).Decode(&body)
				if body.Password != f.password {
					write(401, map[string]any{"session": map[string]any{"valid": false, "sid": nil, "message": "password incorrect"}})
					return
				}
				f.logins++
				sid := "sid-" + string(rune('a'+f.logins))
				f.sessions[sid] = true
				write(200, map[string]any{"session": map[string]any{"valid": true, "sid": sid, "validity": 1800}})
			case http.MethodDelete:
				delete(f.sessions, r.Header.Get("X-FTL-SID"))
				f.logouts++
				w.WriteHeader(204)
			}
			return
		}
		if !f.sessions[r.Header.Get("X-FTL-SID")] {
			write(401, map[string]any{"error": map[string]any{"key": "unauthorized", "message": "Unauthorized", "hint": nil}})
			return
		}
		rest, ok := strings.CutPrefix(r.URL.Path, "/api/config/dns/")
		if !ok {
			w.WriteHeader(404)
			return
		}
		name, item, _ := strings.Cut(rest, "/")
		list := &f.hosts
		if name == "cnameRecords" {
			list = &f.cnames
		}
		switch r.Method {
		case http.MethodGet:
			write(200, map[string]any{"config": map[string]any{"dns": map[string]any{name: *list}}})
		case http.MethodPut:
			if slices.Contains(*list, item) {
				write(400, map[string]any{"error": map[string]any{"key": "bad_request", "message": "Invalid request: Item already present", "hint": "Uniqueness of items is enforced"}})
				return
			}
			*list = append(*list, item)
			write(201, map[string]any{"took": 0.1})
		case http.MethodDelete:
			if !slices.Contains(*list, item) {
				write(404, map[string]any{"error": map[string]any{"key": "not_found", "message": "Item not found", "hint": nil}})
				return
			}
			*list = slices.DeleteFunc(*list, func(s string) bool { return s == item })
			w.WriteHeader(204)
		}
	})
}

func newFake(t *testing.T) (*fakeServer, *Client) {
	f := &fakeServer{password: "app-password", sessions: map[string]bool{}}
	srv := httptest.NewServer(f.handler())
	t.Cleanup(srv.Close)
	return f, New(srv.URL, "app-password", false, 5*time.Second)
}

func TestReadAddDelete(t *testing.T) {
	f, c := newFake(t)
	f.hosts = []string{"192.0.2.1 nas.example.com"}
	ctx := context.Background()

	recs, err := c.Records(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := recs.Touching("nas.example.com"); len(got) != 1 {
		t.Fatalf("Touching = %v", got)
	}

	cn := CNAMEEntry("app.example.com", "docker-host-1.example.com")
	if err := c.Add(ctx, cn); err != nil {
		t.Fatal(err)
	}
	if err := c.Add(ctx, cn); err != nil {
		t.Fatalf("adding twice must succeed: %v", err)
	}
	h := HostEntry("192.0.2.10", "app.example.com")
	if err := c.Add(ctx, h); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.cnames, []string{"app.example.com,docker-host-1.example.com"}) ||
		!slices.Contains(f.hosts, "192.0.2.10 app.example.com") {
		t.Fatalf("server has hosts=%q cnames=%q", f.hosts, f.cnames)
	}
	if err := c.Delete(ctx, cn); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, cn); err != nil {
		t.Fatalf("deleting a missing entry must succeed: %v", err)
	}
	if len(f.cnames) != 0 {
		t.Fatalf("cnames = %q", f.cnames)
	}
	if f.logins != 1 {
		t.Fatalf("logged in %d times, want the session reused", f.logins)
	}
	// Commas and spaces are percent-encoded like encodeURIComponent.
	want := "PUT /api/config/dns/cnameRecords/app.example.com%2Cdocker-host-1.example.com"
	if !slices.Contains(f.paths, want) {
		t.Fatalf("paths %q lack %q", f.paths, want)
	}
	if !slices.Contains(f.paths, "PUT /api/config/dns/hosts/192.0.2.10%20app.example.com") {
		t.Fatalf("paths %q lack the encoded hosts PUT", f.paths)
	}
}

func TestReloginAfterSessionExpires(t *testing.T) {
	f, c := newFake(t)
	ctx := context.Background()
	if _, err := c.Records(ctx); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.sessions = map[string]bool{} // Pi-hole restarted
	f.mu.Unlock()
	if _, err := c.Records(ctx); err != nil {
		t.Fatal(err)
	}
	if f.logins != 2 {
		t.Fatalf("logins = %d, want 2", f.logins)
	}
	c.Logout(ctx)
	if f.logouts != 1 {
		t.Fatalf("logouts = %d", f.logouts)
	}
}

func TestWrongPassword(t *testing.T) {
	f, _ := newFake(t)
	srv := httptest.NewServer(f.handler())
	defer srv.Close()
	c := New(srv.URL+"/", "wrong", false, 5*time.Second)
	_, err := c.Records(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 401 || !strings.Contains(err.Error(), "password incorrect") {
		t.Fatalf("err = %v", err)
	}
}

func TestMissingListIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/auth" {
			_, _ = w.Write([]byte(`{"session":{"valid":true,"sid":"x"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"config":{"dns":{}}}`))
	}))
	defer srv.Close()
	c := New(srv.URL, "pw", false, 5*time.Second)
	if _, err := c.Records(context.Background()); err == nil {
		t.Fatal("a missing list must not read as empty")
	}
}

func TestEscape(t *testing.T) {
	for in, want := range map[string]string{
		"a.example.com,b.example.com": "a.example.com%2Cb.example.com",
		"192.0.2.1 a.example.com":     "192.0.2.1%20a.example.com",
		"2001:db8::1 a.example.com":   "2001%3Adb8%3A%3A1%20a.example.com",
		"a_b-c":                       "a_b-c",
	} {
		if got := escape(in); got != want {
			t.Errorf("escape(%q) = %q, want %q", in, got, want)
		}
	}
}
