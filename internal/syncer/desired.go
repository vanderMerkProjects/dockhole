package syncer

import (
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"dockhole/internal/config"
	"dockhole/internal/docker"
	"dockhole/internal/names"
	"dockhole/internal/pihole"
)

// Want is the record a container asks for under one name.
type Want struct {
	Name    string
	Type    string   // config.TypeCNAME or config.TypeA
	Targets []string // one host name, or sorted addresses
}

// Entries returns the Pi-hole entries that implement w.
func (w Want) Entries() []pihole.Entry {
	if w.Type == config.TypeCNAME {
		return []pihole.Entry{pihole.CNAMEEntry(w.Name, w.Targets[0])}
	}
	out := make([]pihole.Entry, 0, len(w.Targets))
	for _, ip := range w.Targets {
		out = append(out, pihole.HostEntry(ip, w.Name))
	}
	return out
}

func (w Want) describe() string {
	if w.Type == config.TypeCNAME {
		return "CNAME " + w.Targets[0]
	}
	return "A " + strings.Join(w.Targets, ", ")
}

// desired returns the records container c asks for, and the label problems
// found. counts is false when the container should have no records at all:
// not opted in, or stopped while CLEANUP=on_stop.
func desired(cfg *config.Config, c docker.Container) (wants []Want, problems []string, counts bool) {
	label := func(key string) (string, bool) {
		v, ok := c.Labels[cfg.LabelPrefix+"."+key]
		return strings.TrimSpace(v), ok
	}

	enabled := cfg.EnableByDefault
	if v, ok := label("enable"); ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return nil, []string{fmt.Sprintf("%s.enable=%q is not true or false; ignoring the container", cfg.LabelPrefix, v)}, false
		}
		enabled = b
	}
	if !enabled {
		return nil, nil, false
	}
	if cfg.Cleanup == config.CleanupOnStop && !c.Up() {
		return nil, nil, false
	}

	typ := cfg.RecordType
	if v, ok := label("type"); ok && v != "" {
		typ = strings.ToLower(v)
		if typ != config.TypeCNAME && typ != config.TypeA {
			return nil, []string{fmt.Sprintf("%s.type=%q is not cname or a", cfg.LabelPrefix, v)}, true
		}
	}

	targets, problem := targetsFor(cfg, typ, label)
	if problem != "" {
		return nil, []string{problem}, true
	}

	list, problems := namesFor(cfg, c.Labels)
	for _, n := range list {
		if typ == config.TypeCNAME && n == targets[0] {
			problems = append(problems, fmt.Sprintf("%s would be a CNAME to itself; skipping it", n))
			continue
		}
		wants = append(wants, Want{Name: n, Type: typ, Targets: targets})
	}
	if len(wants) == 0 && len(problems) == 0 {
		problems = append(problems, "opted in but no names found ("+namesHint(cfg)+")")
	}
	return wants, problems, true
}

func targetsFor(cfg *config.Config, typ string, label func(string) (string, bool)) ([]string, string) {
	raw, set := label("target")
	set = set && raw != ""
	if typ == config.TypeCNAME {
		t := cfg.HostRecord
		if set {
			t = names.Normalize(raw)
		}
		switch {
		case t == "":
			return nil, fmt.Sprintf("no CNAME target: set HOST_RECORD or %s.target", cfg.LabelPrefix)
		case strings.Contains(t, ","):
			return nil, fmt.Sprintf("%s.target=%q: a CNAME has exactly one target", cfg.LabelPrefix, raw)
		case !names.Valid(t):
			return nil, fmt.Sprintf("%s.target=%q is not a host name", cfg.LabelPrefix, raw)
		}
		return []string{t}, ""
	}

	var ips []string
	if set {
		for _, part := range strings.Split(raw, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			a, err := netip.ParseAddr(part)
			if err != nil || a.Zone() != "" {
				return nil, fmt.Sprintf("%s.target=%q: %q is not an IP address", cfg.LabelPrefix, raw, part)
			}
			ips = append(ips, a.Unmap().String())
		}
	} else {
		for _, a := range cfg.HostIPs {
			ips = append(ips, a.String())
		}
	}
	if len(ips) == 0 {
		return nil, fmt.Sprintf("no address for an A record: set HOST_IP or %s.target", cfg.LabelPrefix)
	}
	slices.Sort(ips)
	return slices.Compact(ips), ""
}

func namesFor(cfg *config.Config, labels map[string]string) ([]string, []string) {
	var problems []string
	var list []string

	fromLabel := func() bool {
		v, ok := labels[cfg.LabelPrefix+".name"]
		if !ok || strings.TrimSpace(v) == "" {
			return false
		}
		valid, invalid := names.SplitList(v)
		for _, bad := range invalid {
			problems = append(problems, fmt.Sprintf("%s.name: %q is not a host name", cfg.LabelPrefix, bad))
		}
		list = valid
		return true
	}
	fromTraefik := func() {
		valid, invalid := names.FromTraefik(labels)
		for _, bad := range invalid {
			problems = append(problems, fmt.Sprintf("Traefik rule host %q is not usable as a DNS name", bad))
		}
		for _, n := range valid {
			if names.InDomains(n, cfg.TraefikDomains) {
				list = append(list, n)
			}
		}
	}

	switch cfg.NameSource {
	case config.SourceLabel:
		fromLabel()
	case config.SourceTraefik:
		fromTraefik()
	case config.SourceBoth:
		if !fromLabel() {
			fromTraefik()
		}
	}
	return list, problems
}

func namesHint(cfg *config.Config) string {
	switch cfg.NameSource {
	case config.SourceTraefik:
		if len(cfg.TraefikDomains) > 0 {
			return "no Traefik Host() rule under TRAEFIK_DOMAINS"
		}
		return "no Traefik Host() rule"
	case config.SourceBoth:
		return "no " + cfg.LabelPrefix + ".name label and no usable Traefik Host() rule"
	}
	return "set " + cfg.LabelPrefix + ".name"
}
