package names

import (
	"slices"
	"testing"
)

func TestValid(t *testing.T) {
	for name, want := range map[string]bool{
		"app.example.com": true, "a": true, "_srv.example.com": true, "x-1.example.com": true,
		"": false, "*.example.com": false, "-a.example.com": false, "a-.example.com": false,
		"a..example.com": false, "a b.example.com": false,
	} {
		if got := Valid(name); got != want {
			t.Errorf("Valid(%q) = %v", name, got)
		}
	}
}

func TestSplitList(t *testing.T) {
	valid, invalid := SplitList(" App.example.com., www.example.com,,app.example.com, *.example.com")
	if !slices.Equal(valid, []string{"app.example.com", "www.example.com"}) || !slices.Equal(invalid, []string{"*.example.com"}) {
		t.Fatalf("valid=%q invalid=%q", valid, invalid)
	}
}

func TestFromTraefik(t *testing.T) {
	labels := map[string]string{
		"traefik.http.routers.web.rule":       "Host(`app.example.com`) || Host(`app.internal.example.com`)",
		"traefik.http.routers.api.rule":       "Host(`api.example.com`) && PathPrefix(`/v1`)",
		"traefik.http.routers.v2.rule":        "Host(`a.example.com`, \"b.example.com\")",
		"traefik.http.routers.re.rule":        "HostRegexp(`^.+\\.example\\.com$`)",
		"traefik.http.routers.wild.rule":      "Host(`*.example.com`)",
		"traefik.http.routers.web.entrypoint": "Host(`ignored.example.com`)",
		"traefik.tcp.routers.db.rule":         "HostSNI(`db.example.com`)",
		"traefik.http.services.web.rule":      "Host(`ignored2.example.com`)",
	}
	valid, invalid := FromTraefik(labels)
	want := []string{"a.example.com", "api.example.com", "app.example.com", "app.internal.example.com", "b.example.com"}
	if !slices.Equal(valid, want) {
		t.Fatalf("valid = %q, want %q", valid, want)
	}
	if !slices.Equal(invalid, []string{"*.example.com"}) {
		t.Fatalf("invalid = %q", invalid)
	}
}

func TestInDomains(t *testing.T) {
	d := []string{"internal.example.com"}
	for name, want := range map[string]bool{
		"internal.example.com": true, "app.internal.example.com": true,
		"app.example.com": false, "badinternal.example.com": false,
	} {
		if got := InDomains(name, d); got != want {
			t.Errorf("InDomains(%q) = %v", name, got)
		}
	}
	if !InDomains("anything.example.org", nil) {
		t.Error("no domains means everything")
	}
}
