package pihole

import (
	"slices"
	"strings"
)

// Kind is one of Pi-hole's two local DNS config arrays.
type Kind string

// The config arrays dockhole edits. The values are their API paths.
const (
	Hosts  Kind = "dns/hosts"        // "IP name [name...]"
	CNAMEs Kind = "dns/cnameRecords" // "alias[,alias...],target[,ttl]"
)

// Entry is one item of a config array. Raw is the item exactly as Pi-hole
// stores it (needed to delete it); Key gives the normalized form to compare.
type Entry struct {
	Kind Kind   `json:"kind"`
	Raw  string `json:"raw"`
}

// HostEntry builds the dns.hosts line for one address and name.
func HostEntry(ip, name string) Entry { return Entry{Hosts, ip + " " + name} }

// CNAMEEntry builds the dns.cnameRecords item for alias → target.
func CNAMEEntry(alias, target string) Entry { return Entry{CNAMEs, alias + "," + target} }

// Key returns the entry normalized: names lowercased, whitespace collapsed.
// Two entries are the same record when their keys are equal.
func (e Entry) Key() Entry {
	if e.Kind == Hosts {
		f := strings.Fields(e.Raw)
		for i := range f {
			f[i] = normName(f[i])
		}
		return Entry{e.Kind, strings.Join(f, " ")}
	}
	parts := strings.Split(e.Raw, ",")
	for i := range parts {
		parts[i] = normName(parts[i])
	}
	return Entry{e.Kind, strings.Join(parts, ",")}
}

func normName(s string) string { return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(s), ".")) }

// Names returns the host names an entry answers for: the names of a hosts
// line, or the aliases of a CNAME item (not its target).
func (e Entry) Names() []string {
	e = e.Key()
	if e.Kind == Hosts {
		f := strings.Fields(e.Raw)
		if len(f) < 2 {
			return nil
		}
		return f[1:]
	}
	aliases, _, _ := e.cnameParts()
	return aliases
}

// cnameParts splits "a,b,target,ttl" into aliases, target and ttl.
func (e Entry) cnameParts() (aliases []string, target, ttl string) {
	e = e.Key()
	parts := strings.Split(e.Raw, ",")
	if n := len(parts); n >= 3 && isDigits(parts[n-1]) {
		ttl, parts = parts[n-1], parts[:n-1]
	}
	if len(parts) < 2 {
		return nil, "", ""
	}
	return parts[:len(parts)-1], parts[len(parts)-1], ttl
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// Without returns the entry with name removed. ok is false when nothing would
// be left, i.e. the entry served only that name.
func (e Entry) Without(name string) (rest Entry, ok bool) {
	e = e.Key()
	if e.Kind == Hosts {
		f := strings.Fields(e.Raw)
		if len(f) < 2 {
			return Entry{}, false
		}
		keep := []string{f[0]}
		for _, n := range f[1:] {
			if n != name {
				keep = append(keep, n)
			}
		}
		if len(keep) < 2 {
			return Entry{}, false
		}
		return Entry{Hosts, strings.Join(keep, " ")}, true
	}
	aliases, target, ttl := e.cnameParts()
	var keep []string
	for _, a := range aliases {
		if a != name {
			keep = append(keep, a)
		}
	}
	if len(keep) == 0 {
		return Entry{}, false
	}
	keep = append(keep, target)
	if ttl != "" {
		keep = append(keep, ttl)
	}
	return Entry{CNAMEs, strings.Join(keep, ",")}, true
}

// Records is a snapshot of both arrays.
type Records struct {
	entries []Entry
}

// NewRecords builds a snapshot from the raw arrays.
func NewRecords(hosts, cnames []string) *Records {
	r := &Records{}
	for _, h := range hosts {
		r.entries = append(r.entries, Entry{Hosts, h})
	}
	for _, c := range cnames {
		r.entries = append(r.entries, Entry{CNAMEs, c})
	}
	return r
}

// Touching returns every entry that answers for name.
func (r *Records) Touching(name string) []Entry {
	var out []Entry
	for _, e := range r.entries {
		if slices.Contains(e.Names(), name) {
			out = append(out, e)
		}
	}
	return out
}

// Find returns the stored entry with the same key as e.
func (r *Records) Find(e Entry) (Entry, bool) {
	k := e.Key()
	for _, x := range r.entries {
		if x.Key() == k {
			return x, true
		}
	}
	return Entry{}, false
}

// Add records that e was written.
func (r *Records) Add(e Entry) {
	if _, ok := r.Find(e); !ok {
		r.entries = append(r.entries, e)
	}
}

// Remove records that e was deleted.
func (r *Records) Remove(e Entry) {
	k := e.Key()
	r.entries = slices.DeleteFunc(r.entries, func(x Entry) bool { return x.Key() == k })
}
