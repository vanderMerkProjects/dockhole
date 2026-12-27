package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) Getenv {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func minimal() map[string]string {
	return map[string]string{
		"PIHOLE_URL":      "https://pihole.example.com/admin/",
		"PIHOLE_PASSWORD": "app-password",
		"HOST_RECORD":     "Docker-Host-1.example.com.",
	}
}

func TestDefaults(t *testing.T) {
	c, err := Load(env(minimal()))
	if err != nil {
		t.Fatal(err)
	}
	checks := map[string]bool{
		"url":       c.PiholeURL == "https://pihole.example.com",
		"host":      c.HostRecord == "docker-host-1.example.com",
		"type":      c.RecordType == TypeCNAME,
		"source":    c.NameSource == SourceLabel,
		"prefix":    c.LabelPrefix == "dockhole",
		"enable":    !c.EnableByDefault,
		"cleanup":   c.Cleanup == CleanupOnRemove,
		"delay":     c.CleanupDelay == 30*time.Second,
		"adopt":     !c.AdoptExisting,
		"conflict":  c.OnConflict == ConflictSkip,
		"reconcile": c.ReconcileOnStart && c.ReconcileInterval == 0,
		"retry":     c.RetryInterval == 30*time.Second,
		"dry":       !c.DryRun,
		"state":     c.StateFile == "/data/state.json",
		"docker":    c.DockerHost == "unix:///var/run/docker.sock",
		"domains":   len(c.TraefikDomains) == 0,
	}
	for name, ok := range checks {
		if !ok {
			t.Errorf("default %s is wrong: %+v", name, c)
		}
	}
}

func TestAllOptions(t *testing.T) {
	m := minimal()
	for k, v := range map[string]string{
		"RECORD_TYPE": "A", "HOST_IP": "192.0.2.10, 2001:db8::10", "HOST_RECORD": "",
		"NAME_SOURCE": "both", "LABEL_PREFIX": "dns.example.", "ENABLE_BY_DEFAULT": "true",
		"TRAEFIK_DOMAINS": "internal.example.com,.lan.example.com", "CLEANUP": "on_stop",
		"CLEANUP_DELAY":  "0",
		"ADOPT_EXISTING": "1", "ON_CONFLICT": "overwrite", "RECONCILE_ON_START": "false",
		"RECONCILE_INTERVAL": "600", "RETRY_INTERVAL": "5", "DRY_RUN": "true",
		"PIHOLE_URL": "http://192.0.2.2:8080/api", "LOG_LEVEL": "debug",
	} {
		m[k] = v
	}
	c, err := Load(env(m))
	if err != nil {
		t.Fatal(err)
	}
	if c.RecordType != TypeA || len(c.HostIPs) != 2 || c.NameSource != SourceBoth || c.LabelPrefix != "dns.example" ||
		!c.EnableByDefault || strings.Join(c.TraefikDomains, " ") != "internal.example.com lan.example.com" ||
		c.Cleanup != CleanupOnStop || !c.AdoptExisting || c.OnConflict != ConflictOverwrite || c.ReconcileOnStart ||
		c.CleanupDelay != 0 || c.ReconcileInterval != 10*time.Minute || c.RetryInterval != 5*time.Second || !c.DryRun ||
		c.PiholeURL != "http://192.0.2.2:8080" {
		t.Fatalf("config = %+v", c)
	}
}

func TestErrorsAreCollected(t *testing.T) {
	_, err := Load(env(map[string]string{
		"RECORD_TYPE":    "mx",
		"CLEANUP":        "sometimes",
		"RETRY_INTERVAL": "0",
		"CLEANUP_DELAY":  "soon",
		"HOST_IP":        "not-an-ip",
	}))
	if err == nil {
		t.Fatal("want errors")
	}
	for _, want := range []string{"PIHOLE_URL is required", "PIHOLE_PASSWORD", "RECORD_TYPE", "CLEANUP", "CLEANUP_DELAY", "RETRY_INTERVAL", "HOST_IP"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error lacks %q:\n%v", want, err)
		}
	}
}

func TestModeRequirements(t *testing.T) {
	m := minimal()
	delete(m, "HOST_RECORD")
	if _, err := Load(env(m)); err == nil || !strings.Contains(err.Error(), "HOST_RECORD is required") {
		t.Fatalf("cname without HOST_RECORD: %v", err)
	}
	m["RECORD_TYPE"] = "a"
	if _, err := Load(env(m)); err == nil || !strings.Contains(err.Error(), "HOST_IP is required") {
		t.Fatalf("a without HOST_IP: %v", err)
	}
}

func TestPasswordFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(path, []byte("from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	m := minimal()
	delete(m, "PIHOLE_PASSWORD")
	m["PIHOLE_PASSWORD_FILE"] = path
	c, err := Load(env(m))
	if err != nil || c.PiholePassword != "from-file" {
		t.Fatalf("password = %q, %v", c.PiholePassword, err)
	}
	m["PIHOLE_PASSWORD"] = "also"
	if _, err := Load(env(m)); err == nil {
		t.Fatal("setting both must fail")
	}
}
