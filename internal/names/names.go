// Package names validates host names and extracts them from container labels.
package names

import (
	"regexp"
	"slices"
	"strings"
)

// Normalize lowercases a name and drops surrounding space and a trailing dot.
func Normalize(name string) string {
	return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(name), "."))
}

// Valid reports whether name (already normalized) is a usable DNS host name:
// 1–253 characters, dot-separated labels of 1–63 letters, digits, '-' or '_',
// no label starting or ending with '-'. Wildcards are not valid.
func Valid(name string) bool {
	if name == "" || len(name) > 253 {
		return false
	}
	for _, label := range strings.Split(name, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			if !labelChar(label[i]) {
				return false
			}
		}
	}
	return true
}

func labelChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_'
}

// SplitList parses a comma-separated list of names. Invalid entries are
// returned separately so the caller can log them.
func SplitList(v string) (valid, invalid []string) {
	for _, part := range strings.Split(v, ",") {
		n := Normalize(part)
		if n == "" {
			continue
		}
		if !Valid(n) {
			invalid = append(invalid, strings.TrimSpace(part))
			continue
		}
		if !slices.Contains(valid, n) {
			valid = append(valid, n)
		}
	}
	return valid, invalid
}

var (
	// Host( ... ) — HostRegexp, HostSNI and HostHeader do not match, because
	// the parenthesis must follow "Host" directly.
	hostCall = regexp.MustCompile(`\bHost\(([^)]*)\)`)
	// The arguments of Host(): backtick- or double-quoted strings. Traefik v2
	// allows several, v3 one.
	quoted = regexp.MustCompile("`([^`]*)`|\"([^\"]*)\"")
)

// FromTraefik returns the host names in the Host() matchers of every
// traefik.http.routers.<name>.rule label, sorted.
func FromTraefik(labels map[string]string) (valid, invalid []string) {
	for key, rule := range labels {
		if !isRouterRule(key) {
			continue
		}
		for _, call := range hostCall.FindAllStringSubmatch(rule, -1) {
			for _, q := range quoted.FindAllStringSubmatch(call[1], -1) {
				raw := q[1] + q[2]
				n := Normalize(raw)
				switch {
				case n == "":
				case !Valid(n):
					if !slices.Contains(invalid, raw) {
						invalid = append(invalid, raw)
					}
				case !slices.Contains(valid, n):
					valid = append(valid, n)
				}
			}
		}
	}
	slices.Sort(valid)
	slices.Sort(invalid)
	return valid, invalid
}

func isRouterRule(key string) bool {
	parts := strings.Split(key, ".")
	return len(parts) == 5 && parts[0] == "traefik" && parts[1] == "http" &&
		parts[2] == "routers" && parts[3] != "" && parts[4] == "rule"
}

// InDomains reports whether name equals one of domains or is below one.
// An empty domain list allows every name.
func InDomains(name string, domains []string) bool {
	if len(domains) == 0 {
		return true
	}
	for _, d := range domains {
		if name == d || strings.HasSuffix(name, "."+d) {
			return true
		}
	}
	return false
}
