// Package state stores which Pi-hole entries dockhole owns. Pi-hole keeps
// local records without a comment field, so ownership cannot be marked in
// Pi-hole itself; this file is the only record of it.
package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"dockhole/internal/pihole"
)

const version = 1

// Record is one name dockhole manages.
type Record struct {
	Name    string         `json:"name"`
	Type    string         `json:"type"`    // cname or a
	Targets []string       `json:"targets"` // CNAME target, or the addresses
	Entries []pihole.Entry `json:"entries"` // what dockhole wrote for this name
	// Owners maps container ID to container name. A record without owners
	// is kept only with CLEANUP=never.
	Owners  map[string]string `json:"owners"`
	Adopted bool              `json:"adopted,omitempty"`
	// Replaced holds entries that ON_CONFLICT=overwrite removed; Remnants the
	// entries written back for other names those entries also served. Both
	// are undone when the record is deleted.
	Replaced []pihole.Entry `json:"replaced,omitempty"`
	Remnants []pihole.Entry `json:"remnants,omitempty"`
	Created  time.Time      `json:"created"`
	// Released is when the last owner let go of the record. The record is
	// deleted CLEANUP_DELAY later unless a container claims the name first,
	// so a container that is recreated keeps its record.
	Released time.Time `json:"released,omitzero"`
}

// State is the whole file.
type State struct {
	Version   int                `json:"version"`
	PiholeURL string             `json:"pihole_url"`
	Records   map[string]*Record `json:"records"`

	path string
}

// Load reads the state file. A missing file is an empty state. A file
// written for another Pi-hole is set aside (renamed to *.other-pihole) and
// an empty state is returned, so records are never deleted from the wrong
// Pi-hole. warn receives a message in that case.
func Load(path, piholeURL string, warn func(string)) (*State, error) {
	s := &State{Version: version, PiholeURL: piholeURL, Records: map[string]*Record{}, path: path}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, fmt.Errorf("state: %w", err)
	}
	var f State
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("state: %s is not valid JSON: %w", path, err)
	}
	if f.Version != version {
		return nil, fmt.Errorf("state: %s has version %d, this build reads version %d", path, f.Version, version)
	}
	if f.PiholeURL != piholeURL {
		aside := path + ".other-pihole"
		if err := os.Rename(path, aside); err != nil {
			return nil, fmt.Errorf("state: setting aside %s: %w", path, err)
		}
		warn(fmt.Sprintf("state file was written for %s, not %s; moved it to %s and starting empty",
			f.PiholeURL, piholeURL, aside))
		return s, nil
	}
	for name, r := range f.Records {
		if r.Owners == nil {
			r.Owners = map[string]string{}
		}
		s.Records[name] = r
	}
	return s, nil
}

// Save writes the state atomically.
func (s *State) Save() error {
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("state: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".state-*.json")
	if err != nil {
		return fmt.Errorf("state: %w", err)
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("state: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("state: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("state: %w", err)
	}
	if err := os.Rename(tmp.Name(), s.path); err != nil {
		return fmt.Errorf("state: %w", err)
	}
	return nil
}

// OwnedBy returns the names of the records a container owns, sorted.
func (s *State) OwnedBy(id string) []string {
	var out []string
	for name, r := range s.Records {
		if _, ok := r.Owners[id]; ok {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// OwnerIDs returns every container ID that owns a record.
func (s *State) OwnerIDs() []string {
	ids := map[string]struct{}{}
	for _, r := range s.Records {
		for id := range r.Owners {
			ids[id] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(ids))
}
