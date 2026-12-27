// Package syncer turns container labels into Pi-hole local DNS records.
//
// Work is level-triggered per container: an event for a container (or a full
// reconcile, for all of them) compares what the container asks for with the
// records dockhole owns and with what Pi-hole holds, and fixes the
// difference. Running the same sync twice changes nothing, so missed or
// repeated events are harmless.
package syncer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"dockhole/internal/config"
	"dockhole/internal/docker"
	"dockhole/internal/pihole"
	"dockhole/internal/state"
)

// Docker is the part of the Docker client the engine uses.
type Docker interface {
	List(ctx context.Context) ([]docker.Container, error)
	Inspect(ctx context.Context, id string) (docker.Container, error)
}

// Pihole is the part of the Pi-hole client the engine uses.
type Pihole interface {
	Records(ctx context.Context) (*pihole.Records, error)
	Add(ctx context.Context, e pihole.Entry) error
	Delete(ctx context.Context, e pihole.Entry) error
}

// Engine applies desired records to Pi-hole. Its sync methods are not safe for
// concurrent use; Run serializes them.
type Engine struct {
	cfg *config.Config
	dk  Docker
	ph  Pihole
	st  *state.State
	log *slog.Logger
	now func() time.Time

	// noted remembers the last message logged per key, so a problem that
	// persists is logged once rather than on every reconcile.
	noted map[string]string

	// In dry run nothing reaches Pi-hole, so these remember what dockhole
	// would have added and deleted, keyed by Entry.Key. They are laid over
	// every new snapshot, so later syncs see the same Pi-hole a real run
	// would and log the same would-add and would-delete lines.
	dryAdded, dryDeleted map[pihole.Entry]pihole.Entry
}

// New returns an engine.
func New(cfg *config.Config, dk Docker, ph Pihole, st *state.State, log *slog.Logger) *Engine {
	return &Engine{
		cfg: cfg, dk: dk, ph: ph, st: st, log: log, now: time.Now, noted: map[string]string{},
		dryAdded: map[pihole.Entry]pihole.Entry{}, dryDeleted: map[pihole.Entry]pihole.Entry{},
	}
}

// batch carries one Pi-hole snapshot through a round of syncs.
type batch struct {
	ctx   context.Context
	recs  *pihole.Records
	dirty bool
}

// ReconcileAll syncs every container, plus records whose owners are gone.
func (e *Engine) ReconcileAll(ctx context.Context) error {
	list, err := e.dk.List(ctx)
	if err != nil {
		return err
	}
	b, err := e.begin(ctx)
	if err != nil {
		return err
	}
	byID := map[string]*docker.Container{}
	for i := range list {
		byID[list[i].ID] = &list[i]
	}
	ids := slices.Sorted(maps.Keys(byID))
	for _, id := range e.st.OwnerIDs() {
		if _, ok := byID[id]; !ok {
			ids = append(ids, id)
		}
	}
	for _, id := range ids {
		if err := e.syncOne(b, id, byID[id]); err != nil {
			return e.finish(b, err)
		}
	}
	// Ownerless records are kept only with CLEANUP=never; after a switch
	// to another policy they are cleaned up here.
	if e.cfg.Cleanup != config.CleanupNever {
		for _, name := range slices.Sorted(maps.Keys(e.st.Records)) {
			if r := e.st.Records[name]; len(r.Owners) == 0 {
				if err := e.remove(b, r); err != nil {
					return e.finish(b, err)
				}
			}
		}
	}
	return e.finish(b, nil)
}

// SyncContainers syncs the given containers only.
func (e *Engine) SyncContainers(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	b, err := e.begin(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		c, err := e.dk.Inspect(ctx, id)
		var cp *docker.Container
		switch {
		case errors.Is(err, docker.ErrNotFound):
		case err != nil:
			return e.finish(b, err)
		default:
			cp = &c
		}
		if err := e.syncOne(b, id, cp); err != nil {
			return e.finish(b, err)
		}
	}
	return e.finish(b, nil)
}

func (e *Engine) begin(ctx context.Context) (*batch, error) {
	recs, err := e.ph.Records(ctx)
	if err != nil {
		return nil, err
	}
	if e.cfg.DryRun {
		e.overlayDryRun(recs)
	}
	return &batch{ctx: ctx, recs: recs}, nil
}

// overlayDryRun lays the would-be changes over a fresh snapshot. A change
// Pi-hole has since made by itself (someone added an entry dockhole would
// add, or deleted one it would delete) is dropped first, so the overlay only
// ever holds the difference from live Pi-hole, and add and del can cancel an
// opposite change safely. An entry deleted and re-created between two syncs
// looks untouched and stays hidden; restart a dry run for a fresh view.
func (e *Engine) overlayDryRun(recs *pihole.Records) {
	for k, en := range e.dryAdded {
		if _, ok := recs.Find(en); ok {
			delete(e.dryAdded, k)
		}
	}
	for k, en := range e.dryDeleted {
		if _, ok := recs.Find(en); !ok {
			delete(e.dryDeleted, k)
		}
	}
	for _, en := range e.dryDeleted {
		recs.Remove(en)
	}
	for _, en := range e.dryAdded {
		recs.Add(en)
	}
}

// finish saves the state if it changed, also after a partial failure, so
// entries already written are not forgotten.
func (e *Engine) finish(b *batch, err error) error {
	if b.dirty && !e.cfg.DryRun {
		if serr := e.st.Save(); serr != nil {
			return errors.Join(err, serr)
		}
	}
	return err
}

// syncOne makes Pi-hole match what container id asks for. c is nil when the
// container no longer exists.
func (e *Engine) syncOne(b *batch, id string, c *docker.Container) error {
	var wants []Want
	cname := shortID(id)
	if c != nil {
		if c.Name != "" {
			cname = c.Name
		}
		var problems []string
		wants, problems, _ = desired(e.cfg, *c)
		e.noteProblems(id, cname, problems)
	} else {
		delete(e.noted, "container:"+id)
	}

	byName := map[string]Want{}
	for _, w := range wants {
		byName[w.Name] = w
	}
	for _, name := range e.st.OwnedBy(id) {
		if _, still := byName[name]; !still {
			if err := e.release(b, e.st.Records[name], id); err != nil {
				return err
			}
		}
	}
	for _, w := range wants {
		if err := e.ensure(b, w, id, cname); err != nil {
			return err
		}
	}
	return nil
}

// ensure makes the record w exist on behalf of container id.
func (e *Engine) ensure(b *batch, w Want, id, cname string) error {
	if r := e.st.Records[w.Name]; r != nil {
		return e.ensureOwned(b, r, w, id, cname)
	}

	have := b.recs.Touching(w.Name)
	want := w.Entries()
	log := e.log.With("name", w.Name, "container", cname)

	switch {
	case len(have) == 0:
		// Track the record before writing, so a partial write (one of
		// several A entries) is still owned and cleaned up later.
		r := e.newRecord(w, nil, id, cname)
		e.st.Records[w.Name] = r
		b.dirty = true
		for _, en := range want {
			if err := e.add(b, en); err != nil {
				if len(r.Entries) == 0 {
					delete(e.st.Records, w.Name)
				}
				return e.permanent(err, log, "could not create record")
			}
			r.Entries = append(r.Entries, en)
		}
		e.clearNote("name:" + w.Name)
		e.changed(log, slog.LevelInfo, "created record", "record", w.describe())

	case sameEntries(have, want):
		if !e.cfg.AdoptExisting {
			e.note("name:"+w.Name, slog.LevelInfo, "record already exists in Pi-hole; leaving it alone (ADOPT_EXISTING=false)", log, "record", w.describe())
			return nil
		}
		r := e.newRecord(w, have, id, cname)
		r.Adopted = true
		e.st.Records[w.Name] = r
		b.dirty = true
		e.clearNote("name:" + w.Name)
		if e.cfg.DryRun {
			log.Info("dry run: would adopt existing record", "record", w.describe())
		} else {
			log.Info("adopted existing record", "record", w.describe())
		}

	case e.cfg.OnConflict == config.ConflictSkip:
		e.note("name:"+w.Name, slog.LevelWarn, "name already exists in Pi-hole with another target; skipping (ON_CONFLICT=skip)", log,
			"existing", describeEntries(have), "wanted", w.describe())

	default: // overwrite
		r := e.newRecord(w, nil, id, cname)
		e.st.Records[w.Name] = r
		b.dirty = true
		if err := e.displace(b, r, have); err != nil {
			return err
		}
		for _, en := range want {
			if err := e.add(b, en); err != nil {
				return e.permanent(err, log, "could not create record")
			}
			r.Entries = append(r.Entries, en)
		}
		e.clearNote("name:" + w.Name)
		e.changed(log, slog.LevelWarn, "overwrote existing record (ON_CONFLICT=overwrite); it is restored when this record is removed",
			"replaced", describeEntries(have), "record", w.describe())
	}
	return nil
}

// ensureOwned updates a record dockhole already owns.
func (e *Engine) ensureOwned(b *batch, r *state.Record, w Want, id, cname string) error {
	log := e.log.With("name", w.Name, "container", cname)
	same := r.Type == w.Type && slices.Equal(r.Targets, w.Targets)

	others := 0
	for oid := range r.Owners {
		if oid != id {
			others++
		}
	}
	if !same && others > 0 {
		// Two containers on this host want different targets for one name.
		// The first one keeps it.
		if _, ok := r.Owners[id]; ok {
			delete(r.Owners, id)
			b.dirty = true
		}
		e.note("claim:"+w.Name+":"+id, slog.LevelWarn, "name is already claimed by another container with a different target; skipping", log,
			"claimed_by", strings.Join(slices.Sorted(maps.Values(r.Owners)), ", "), "existing", describeRecord(r), "wanted", w.describe())
		return nil
	}
	e.clearNote("claim:" + w.Name + ":" + id)

	want := w.Entries()
	// Entries for this name that dockhole did not write: someone added them
	// after dockhole took the name.
	var foreign []pihole.Entry
	for _, h := range b.recs.Touching(w.Name) {
		if !containsKey(r.Entries, h) && !containsKey(want, h) {
			foreign = append(foreign, h)
		}
	}
	if len(foreign) > 0 {
		if e.cfg.OnConflict == config.ConflictOverwrite {
			if err := e.displace(b, r, foreign); err != nil {
				return err
			}
			e.changed(log, slog.LevelWarn, "removed entries added outside dockhole for a name it manages (ON_CONFLICT=overwrite)", "removed", describeEntries(foreign))
		} else {
			e.note("foreign:"+w.Name, slog.LevelWarn, "Pi-hole has entries for this name that dockhole did not write; leaving them (ON_CONFLICT=skip)", log,
				"entries", describeEntries(foreign))
		}
	} else {
		e.clearNote("foreign:" + w.Name)
	}

	changed := !same
	var keep []pihole.Entry
	for _, old := range r.Entries {
		if containsKey(want, old) {
			keep = append(keep, old)
			continue
		}
		if err := e.del(b, old); err != nil {
			return e.permanent(err, log, "could not delete old entry")
		}
		changed = true
	}
	r.Entries = keep
	for _, en := range want {
		if _, ok := b.recs.Find(en); ok {
			if !containsKey(r.Entries, en) {
				r.Entries = append(r.Entries, en)
			}
			continue
		}
		if err := e.add(b, en); err != nil {
			return e.permanent(err, log, "could not write record")
		}
		if !containsKey(r.Entries, en) {
			r.Entries = append(r.Entries, en)
		}
		if same {
			e.changed(log, slog.LevelInfo, "restored record missing from Pi-hole", "record", w.describe())
		}
		changed = true
	}
	if !same {
		e.changed(log, slog.LevelInfo, "updated record", "from", describeRecord(r), "record", w.describe())
		r.Type, r.Targets = w.Type, w.Targets
	}
	if r.Owners[id] != cname {
		r.Owners[id] = cname
		changed = true
	}
	if changed {
		b.dirty = true
	}
	return nil
}

// release drops container id as an owner of r, and removes the record when no
// owner is left (unless CLEANUP=never).
func (e *Engine) release(b *batch, r *state.Record, id string) error {
	cname := r.Owners[id]
	delete(r.Owners, id)
	b.dirty = true
	if len(r.Owners) > 0 {
		return nil
	}
	if e.cfg.Cleanup == config.CleanupNever {
		e.log.Info("container no longer uses record; keeping it (CLEANUP=never)", "name", r.Name, "container", cname)
		return nil
	}
	return e.remove(b, r)
}

// remove deletes a record dockhole owns and restores what it replaced.
func (e *Engine) remove(b *batch, r *state.Record) error {
	log := e.log.With("name", r.Name)
	for _, en := range slices.Concat(r.Entries, r.Remnants) {
		if err := e.del(b, en); err != nil {
			return e.permanent(err, log, "could not delete entry")
		}
	}
	for _, en := range r.Replaced {
		if err := e.add(b, en); err != nil {
			if perr := e.permanent(err, log, "could not restore replaced entry", "entry", en.Raw); perr != nil {
				return perr
			}
		}
	}
	delete(e.st.Records, r.Name)
	b.dirty = true
	if len(r.Replaced) > 0 {
		e.changed(log, slog.LevelInfo, "deleted record and restored the entries it replaced", "record", describeRecord(r), "restored", describeEntries(r.Replaced))
	} else {
		e.changed(log, slog.LevelInfo, "deleted record", "record", describeRecord(r))
	}
	return nil
}

// displace deletes entries in the way of r, remembering them so they can be
// restored. Entries that also serve other names are written back without
// r's name.
func (e *Engine) displace(b *batch, r *state.Record, entries []pihole.Entry) error {
	log := e.log.With("name", r.Name)
	for _, en := range entries {
		if err := e.del(b, en); err != nil {
			return e.permanent(err, log, "could not replace entry")
		}
		r.Replaced = append(r.Replaced, en)
		if rest, ok := en.Without(r.Name); ok {
			if err := e.add(b, rest); err != nil {
				return e.permanent(err, log, "could not write back entry for other names")
			}
			r.Remnants = append(r.Remnants, rest)
		}
	}
	b.dirty = true
	return nil
}

func (e *Engine) newRecord(w Want, entries []pihole.Entry, id, cname string) *state.Record {
	return &state.Record{
		Name:    w.Name,
		Type:    w.Type,
		Targets: w.Targets,
		Entries: slices.Clone(entries),
		Owners:  map[string]string{id: cname},
		Created: e.now().UTC(),
	}
}

func (e *Engine) add(b *batch, en pihole.Entry) error {
	if e.cfg.DryRun {
		e.log.Info("dry run: would add", "array", string(en.Kind), "entry", en.Raw)
		if _, ok := e.dryDeleted[en.Key()]; ok {
			delete(e.dryDeleted, en.Key())
		} else {
			e.dryAdded[en.Key()] = en
		}
	} else if err := e.ph.Add(b.ctx, en); err != nil {
		return err
	}
	b.recs.Add(en)
	return nil
}

func (e *Engine) del(b *batch, en pihole.Entry) error {
	// Delete the entry as Pi-hole stores it, which may differ in case or
	// spacing from what dockhole wrote.
	stored, ok := b.recs.Find(en)
	if !ok {
		return nil
	}
	if e.cfg.DryRun {
		e.log.Info("dry run: would delete", "array", string(stored.Kind), "entry", stored.Raw)
		if _, ok := e.dryAdded[stored.Key()]; ok {
			delete(e.dryAdded, stored.Key())
		} else {
			e.dryDeleted[stored.Key()] = stored
		}
	} else if err := e.ph.Delete(b.ctx, stored); err != nil {
		return err
	}
	b.recs.Remove(stored)
	return nil
}

// changed logs a change dockhole made in Pi-hole. In dry run it logs nothing:
// the would-add and would-delete lines already say what would change, and a
// line claiming the change was made would be false.
func (e *Engine) changed(log *slog.Logger, level slog.Level, msg string, args ...any) {
	if !e.cfg.DryRun {
		log.Log(context.Background(), level, msg, args...)
	}
}

// permanent logs an error Pi-hole will keep returning (a rejected request)
// and swallows it, so one bad record does not stall all others in a retry
// loop. Other errors (network, server, login) are returned to be retried.
func (e *Engine) permanent(err error, log *slog.Logger, msg string, args ...any) error {
	if IsPermanent(err) {
		log.Error(msg, append(args, "error", err)...)
		return nil
	}
	return err
}

// IsPermanent reports whether retrying err cannot help: Pi-hole rejected the
// request itself (HTTP 4xx other than 401/408/429).
func IsPermanent(err error) bool {
	var apiErr *pihole.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.Status {
	case http.StatusUnauthorized, http.StatusRequestTimeout, http.StatusTooManyRequests:
		return false
	}
	return apiErr.Status >= 400 && apiErr.Status < 500
}

func (e *Engine) noteProblems(id, cname string, problems []string) {
	key := "container:" + id
	msg := strings.Join(problems, "; ")
	if msg == "" {
		delete(e.noted, key)
		return
	}
	e.note(key, slog.LevelWarn, "label problem", e.log.With("container", cname), "detail", msg)
}

// note logs msg once per key until the message (with its arguments) changes.
func (e *Engine) note(key string, level slog.Level, msg string, log *slog.Logger, args ...any) {
	sig := msg + fmt.Sprint(args...)
	if e.noted[key] == sig {
		return
	}
	e.noted[key] = sig
	log.Log(context.Background(), level, msg, args...)
}

func (e *Engine) clearNote(key string) { delete(e.noted, key) }

func sameEntries(have, want []pihole.Entry) bool {
	if len(have) != len(want) {
		return false
	}
	for _, h := range have {
		if !containsKey(want, h) {
			return false
		}
	}
	return true
}

func containsKey(list []pihole.Entry, e pihole.Entry) bool {
	k := e.Key()
	return slices.ContainsFunc(list, func(x pihole.Entry) bool { return x.Key() == k })
}

func describeEntries(list []pihole.Entry) string {
	parts := make([]string, 0, len(list))
	for _, en := range list {
		if en.Kind == pihole.CNAMEs {
			parts = append(parts, "CNAME "+en.Raw)
		} else {
			parts = append(parts, "host "+en.Raw)
		}
	}
	return strings.Join(parts, "; ")
}

func describeRecord(r *state.Record) string {
	return Want{Name: r.Name, Type: r.Type, Targets: r.Targets}.describe()
}

func shortID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}
