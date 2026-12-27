// Package config reads dockhole's settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"dockhole/internal/names"
)

// Record types.
const (
	TypeCNAME = "cname"
	TypeA     = "a"
)

// Name sources.
const (
	SourceLabel   = "label"
	SourceTraefik = "traefik"
	SourceBoth    = "both"
)

// Cleanup policies.
const (
	CleanupNever    = "never"
	CleanupOnRemove = "on_remove"
	CleanupOnStop   = "on_stop"
)

// Conflict policies.
const (
	ConflictSkip      = "skip"
	ConflictOverwrite = "overwrite"
)

// Config holds every setting. Load fills it from the environment.
type Config struct {
	PiholeURL         string // base URL, without /api
	PiholePassword    string
	PiholeInsecureTLS bool
	PiholeTimeout     time.Duration

	HostRecord string       // default CNAME target
	HostIPs    []netip.Addr // default A/AAAA addresses
	RecordType string

	NameSource      string
	LabelPrefix     string
	EnableByDefault bool
	TraefikDomains  []string

	Cleanup       string
	CleanupDelay  time.Duration
	AdoptExisting bool
	OnConflict    string

	ReconcileOnStart  bool
	ReconcileInterval time.Duration
	RetryInterval     time.Duration
	DryRun            bool

	StateFile  string
	DockerHost string
	LogLevel   slog.Level
}

// Getenv looks up a variable; os.LookupEnv in production, a map in tests.
type Getenv func(string) (string, bool)

// Load reads and validates the configuration. All problems are reported
// together so a misconfigured container says everything that is wrong at once.
func Load(getenv Getenv) (*Config, error) {
	r := reader{getenv: getenv}
	c := &Config{}

	c.PiholeURL = r.str("PIHOLE_URL", "")
	c.PiholePassword = r.secret("PIHOLE_PASSWORD")
	c.PiholeInsecureTLS = r.boolean("PIHOLE_INSECURE_TLS", false)
	c.PiholeTimeout = r.seconds("PIHOLE_TIMEOUT", 15*time.Second, false)

	c.HostRecord = strings.ToLower(strings.TrimSuffix(r.str("HOST_RECORD", ""), "."))
	c.HostIPs = r.ips("HOST_IP")
	c.RecordType = r.choice("RECORD_TYPE", TypeCNAME, TypeCNAME, TypeA)

	c.NameSource = r.choice("NAME_SOURCE", SourceLabel, SourceLabel, SourceTraefik, SourceBoth)
	c.LabelPrefix = strings.TrimSuffix(r.str("LABEL_PREFIX", "dockhole"), ".")
	c.EnableByDefault = r.boolean("ENABLE_BY_DEFAULT", false)
	c.TraefikDomains = r.domains("TRAEFIK_DOMAINS")

	c.Cleanup = r.choice("CLEANUP", CleanupOnRemove, CleanupNever, CleanupOnRemove, CleanupOnStop)
	c.CleanupDelay = r.seconds("CLEANUP_DELAY", 30*time.Second, true)
	c.AdoptExisting = r.boolean("ADOPT_EXISTING", false)
	c.OnConflict = r.choice("ON_CONFLICT", ConflictSkip, ConflictSkip, ConflictOverwrite)

	c.ReconcileOnStart = r.boolean("RECONCILE_ON_START", true)
	c.ReconcileInterval = r.seconds("RECONCILE_INTERVAL", 0, true)
	c.RetryInterval = r.seconds("RETRY_INTERVAL", 30*time.Second, false)
	c.DryRun = r.boolean("DRY_RUN", false)

	c.StateFile = r.str("STATE_FILE", "/data/state.json")
	c.DockerHost = r.str("DOCKER_HOST", "unix:///var/run/docker.sock")
	c.LogLevel = r.level("LOG_LEVEL", slog.LevelInfo)

	r.validate(c)
	if len(r.errs) > 0 {
		return nil, errors.Join(r.errs...)
	}
	return c, nil
}

type reader struct {
	getenv Getenv
	errs   []error
}

func (r *reader) fail(format string, args ...any) {
	r.errs = append(r.errs, fmt.Errorf(format, args...))
}

func (r *reader) str(key, def string) string {
	if v, ok := r.getenv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

// secret reads KEY, or the file named by KEY_FILE (Docker secrets).
func (r *reader) secret(key string) string {
	v, _ := r.getenv(key)
	file := r.str(key+"_FILE", "")
	if v != "" && file != "" {
		r.fail("set %s or %s_FILE, not both", key, key)
		return ""
	}
	if file == "" {
		return v
	}
	b, err := os.ReadFile(file)
	if err != nil {
		r.fail("%s_FILE: %v", key, err)
		return ""
	}
	return strings.TrimRight(string(b), "\r\n")
}

func (r *reader) boolean(key string, def bool) bool {
	v := r.str(key, "")
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		r.fail("%s: %q is not true or false", key, v)
		return def
	}
	return b
}

func (r *reader) choice(key, def string, allowed ...string) string {
	v := strings.ToLower(r.str(key, def))
	for _, a := range allowed {
		if v == a {
			return v
		}
	}
	r.fail("%s: %q is not one of %s", key, v, strings.Join(allowed, ", "))
	return def
}

func (r *reader) seconds(key string, def time.Duration, zeroOK bool) time.Duration {
	v := r.str(key, "")
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 || (n == 0 && !zeroOK) {
		if zeroOK {
			r.fail("%s: %q must be a whole number of seconds (0 = off)", key, v)
		} else {
			r.fail("%s: %q must be a positive whole number of seconds", key, v)
		}
		return def
	}
	return time.Duration(n) * time.Second
}

func (r *reader) ips(key string) []netip.Addr {
	var out []netip.Addr
	for _, part := range splitList(r.str(key, "")) {
		a, err := netip.ParseAddr(part)
		if err != nil || a.Zone() != "" {
			r.fail("%s: %q is not an IP address", key, part)
			continue
		}
		out = append(out, a.Unmap())
	}
	return out
}

func (r *reader) domains(key string) []string {
	var out []string
	for _, part := range splitList(r.str(key, "")) {
		d := strings.ToLower(strings.TrimPrefix(strings.TrimSuffix(part, "."), "."))
		if !names.Valid(d) {
			r.fail("%s: %q is not a domain name", key, part)
			continue
		}
		out = append(out, d)
	}
	return out
}

func (r *reader) level(key string, def slog.Level) slog.Level {
	v := r.str(key, "")
	if v == "" {
		return def
	}
	var l slog.Level
	if err := l.UnmarshalText([]byte(v)); err != nil {
		r.fail("%s: %q is not debug, info, warn or error", key, v)
		return def
	}
	return l
}

func (r *reader) validate(c *Config) {
	if c.PiholeURL == "" {
		r.fail("PIHOLE_URL is required")
	} else {
		u, err := url.Parse(c.PiholeURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			r.fail("PIHOLE_URL: %q must be an http:// or https:// URL", c.PiholeURL)
		} else {
			// Accept the base URL, the /admin page or the /api root.
			p := strings.TrimRight(u.Path, "/")
			p = strings.TrimSuffix(strings.TrimSuffix(p, "/api"), "/admin")
			u.Path, u.RawQuery, u.Fragment = p, "", ""
			c.PiholeURL = strings.TrimRight(u.String(), "/")
		}
	}
	if c.PiholePassword == "" {
		r.fail("PIHOLE_PASSWORD (or PIHOLE_PASSWORD_FILE) is required")
	}
	if c.HostRecord != "" && !names.Valid(c.HostRecord) {
		r.fail("HOST_RECORD: %q is not a host name", c.HostRecord)
	}
	switch c.RecordType {
	case TypeCNAME:
		if c.HostRecord == "" {
			r.fail("HOST_RECORD is required when RECORD_TYPE=cname")
		}
	case TypeA:
		if len(c.HostIPs) == 0 {
			r.fail("HOST_IP is required when RECORD_TYPE=a")
		}
	}
	if c.LabelPrefix == "" || strings.ContainsAny(c.LabelPrefix, " \t=") {
		r.fail("LABEL_PREFIX: %q is not a usable label prefix", c.LabelPrefix)
	}
	if c.StateFile == "" {
		r.fail("STATE_FILE must not be empty")
	}
	if !strings.HasPrefix(c.DockerHost, "unix://") && !strings.HasPrefix(c.DockerHost, "tcp://") {
		r.fail("DOCKER_HOST: %q must start with unix:// or tcp://", c.DockerHost)
	}
}

// splitList splits a comma-separated value and drops empty items.
func splitList(v string) []string {
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
