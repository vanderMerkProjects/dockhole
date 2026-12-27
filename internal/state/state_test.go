package state

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dockhole/internal/pihole"
)

func TestRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "state.json")
	s, err := Load(path, "http://pihole.example.com", nil)
	if err != nil {
		t.Fatal(err)
	}
	s.Records["app.example.com"] = &Record{
		Name: "app.example.com", Type: "cname", Targets: []string{"docker-host-1.example.com"},
		Entries: []pihole.Entry{pihole.CNAMEEntry("app.example.com", "docker-host-1.example.com")},
		Owners:  map[string]string{"abc": "web"},
	}
	if err := s.Save(); err != nil {
		t.Fatal(err)
	}
	r, err := Load(path, "http://pihole.example.com", nil)
	if err != nil {
		t.Fatal(err)
	}
	got := r.Records["app.example.com"]
	if got == nil || got.Owners["abc"] != "web" || got.Entries[0].Kind != pihole.CNAMEs {
		t.Fatalf("got %+v", got)
	}
	if ids := r.OwnerIDs(); len(ids) != 1 || ids[0] != "abc" {
		t.Fatalf("OwnerIDs = %v", ids)
	}
	if names := r.OwnedBy("abc"); len(names) != 1 {
		t.Fatalf("OwnedBy = %v", names)
	}
}

func TestOtherPiholeIsSetAside(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	s, _ := Load(path, "http://pihole-a.example.com", nil)
	s.Records["x.example.com"] = &Record{Name: "x.example.com", Owners: map[string]string{}}
	if err := s.Save(); err != nil {
		t.Fatal(err)
	}
	var warned string
	r, err := Load(path, "http://pihole-b.example.com", func(m string) { warned = m })
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Records) != 0 || !strings.Contains(warned, "pihole-a") {
		t.Fatalf("records=%v warned=%q", r.Records, warned)
	}
	if _, err := os.Stat(path + ".other-pihole"); err != nil {
		t.Fatal("old state must be kept aside")
	}
}

func TestCorruptFileIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	_ = os.WriteFile(path, []byte("{not json"), 0o600)
	if _, err := Load(path, "http://pihole.example.com", nil); err == nil {
		t.Fatal("a corrupt state file must stop startup rather than be overwritten")
	}
}
