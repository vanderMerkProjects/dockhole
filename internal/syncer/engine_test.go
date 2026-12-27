package syncer

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"dockhole/internal/config"
	"dockhole/internal/docker"
	"dockhole/internal/pihole"
	"dockhole/internal/state"
)

// ── fakes ──────────────────────────────────────────────────────────────────

type fakeDocker struct{ containers map[string]docker.Container }

func (f *fakeDocker) List(context.Context) ([]docker.Container, error) {
	var out []docker.Container
	for _, c := range f.containers {
		out = append(out, c)
	}
	return out, nil
}

func (f *fakeDocker) Inspect(_ context.Context, id string) (docker.Container, error) {
	c, ok := f.containers[id]
	if !ok {
		return docker.Container{}, docker.ErrNotFound
	}
	return c, nil
}

type fakePihole struct {
	mu            sync.Mutex
	hosts, cnames []string
	writes        []string
	reads         int
	failWith      error // returned by every call when set
	failAdd       error // returned by Add when set
	rejectAdd     string
	rejectDelete  bool // Delete fails with a permanent 403
}

func (f *fakePihole) setFail(err error) {
	f.mu.Lock()
	f.failWith = err
	f.mu.Unlock()
}

func (f *fakePihole) Records(context.Context) (*pihole.Records, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	if f.failWith != nil {
		return nil, f.failWith
	}
	return pihole.NewRecords(slices.Clone(f.hosts), slices.Clone(f.cnames)), nil
}

func (f *fakePihole) readCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads
}

func (f *fakePihole) cnameList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.cnames)
}

func (f *fakePihole) list(k pihole.Kind) *[]string {
	if k == pihole.Hosts {
		return &f.hosts
	}
	return &f.cnames
}

func (f *fakePihole) Add(_ context.Context, e pihole.Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failWith != nil {
		return f.failWith
	}
	if f.failAdd != nil {
		return f.failAdd
	}
	if f.rejectAdd != "" && e.Raw == f.rejectAdd {
		return &pihole.APIError{Status: 400, Message: "Invalid value"}
	}
	f.writes = append(f.writes, "+"+e.Raw)
	l := f.list(e.Kind)
	if !slices.Contains(*l, e.Raw) {
		*l = append(*l, e.Raw)
	}
	return nil
}

func (f *fakePihole) Delete(_ context.Context, e pihole.Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failWith != nil {
		return f.failWith
	}
	if f.rejectDelete {
		return &pihole.APIError{Status: 403, Message: "Forbidden"}
	}
	f.writes = append(f.writes, "-"+e.Raw)
	l := f.list(e.Kind)
	*l = slices.DeleteFunc(*l, func(s string) bool { return s == e.Raw })
	return nil
}

// ── harness ────────────────────────────────────────────────────────────────

// lockedBuffer collects log output; the runner logs from several goroutines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// take returns what was logged since the last call.
func (b *lockedBuffer) take() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.buf.String()
	b.buf.Reset()
	return s
}

type harness struct {
	t    *testing.T
	logs *lockedBuffer
	cfg  *config.Config
	dk   *fakeDocker
	ph   *fakePihole
	st   *state.State
	eng  *Engine
}

func baseConfig() *config.Config {
	return &config.Config{
		PiholeURL:        "http://pihole.example.com",
		HostRecord:       "docker-host-1.example.com",
		RecordType:       config.TypeCNAME,
		NameSource:       config.SourceLabel,
		LabelPrefix:      "dockhole",
		Cleanup:          config.CleanupOnRemove,
		OnConflict:       config.ConflictSkip,
		ReconcileOnStart: true,
		RetryInterval:    time.Second,
	}
}

func newHarness(t *testing.T, mutate ...func(*config.Config)) *harness {
	t.Helper()
	cfg := baseConfig()
	for _, m := range mutate {
		m(cfg)
	}
	cfg.StateFile = filepath.Join(t.TempDir(), "state.json")
	st, err := state.Load(cfg.StateFile, cfg.PiholeURL, func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, logs: &lockedBuffer{}, cfg: cfg, dk: &fakeDocker{containers: map[string]docker.Container{}}, ph: &fakePihole{}, st: st}
	h.eng = New(cfg, h.dk, h.ph, st, slog.New(slog.NewTextHandler(h.logs, nil)))
	return h
}

func (h *harness) run(name, state string, labels ...string) {
	m := map[string]string{}
	for _, l := range labels {
		k, v, _ := strings.Cut(l, "=")
		m[k] = v
	}
	h.dk.containers[name] = docker.Container{ID: name, Name: name, Labels: m, State: state}
}

func (h *harness) sync(ids ...string) {
	h.t.Helper()
	if err := h.eng.SyncContainers(context.Background(), ids); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) reconcile() {
	h.t.Helper()
	if err := h.eng.ReconcileAll(context.Background()); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) wantCNAMEs(want ...string) {
	h.t.Helper()
	got := slices.Sorted(slices.Values(h.ph.cnames))
	slices.Sort(want)
	if !slices.Equal(got, want) {
		h.t.Fatalf("cnameRecords = %q, want %q", got, want)
	}
}

func (h *harness) wantHosts(want ...string) {
	h.t.Helper()
	got := slices.Sorted(slices.Values(h.ph.hosts))
	slices.Sort(want)
	if !slices.Equal(got, want) {
		h.t.Fatalf("hosts = %q, want %q", got, want)
	}
}

func (h *harness) wantOwned(want ...string) {
	h.t.Helper()
	var got []string
	for n := range h.st.Records {
		got = append(got, n)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		h.t.Fatalf("owned = %q, want %q", got, want)
	}
}

const on = "dockhole.enable=true"

// ── tests ──────────────────────────────────────────────────────────────────

func TestCreatesCNAMEFromLabelsAndIsIdempotent(t *testing.T) {
	h := newHarness(t)
	h.run("app", "running", on, "dockhole.name=app.example.com, www.example.com")
	h.reconcile()
	h.wantCNAMEs("app.example.com,docker-host-1.example.com", "www.example.com,docker-host-1.example.com")
	h.wantOwned("app.example.com", "www.example.com")

	h.ph.writes = nil
	h.reconcile()
	h.sync("app")
	if len(h.ph.writes) != 0 {
		t.Fatalf("second run wrote %q", h.ph.writes)
	}
}

func TestIgnoresContainersThatDoNotOptIn(t *testing.T) {
	h := newHarness(t)
	h.run("plain", "running", "dockhole.name=plain.example.com")
	h.run("off", "running", "dockhole.enable=false", "dockhole.name=off.example.com")
	h.run("bad", "running", "dockhole.enable=maybe", "dockhole.name=bad.example.com")
	h.reconcile()
	h.wantCNAMEs()
}

func TestEnableByDefaultMakesItOptOut(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.EnableByDefault = true })
	h.run("plain", "running", "dockhole.name=plain.example.com")
	h.run("off", "running", "dockhole.enable=false", "dockhole.name=off.example.com")
	h.reconcile()
	h.wantCNAMEs("plain.example.com,docker-host-1.example.com")
}

func TestCustomLabelPrefix(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.LabelPrefix = "dns.example" })
	h.run("app", "running", "dns.example.enable=true", "dns.example.name=app.example.com")
	h.run("other", "running", on, "dockhole.name=other.example.com")
	h.reconcile()
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
}

func TestCleanupOnRemoveKeepsStoppedAndDeletesRemoved(t *testing.T) {
	h := newHarness(t)
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.run("app", "exited", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantCNAMEs()
	h.wantOwned()
}

func TestCleanupOnStopDeletesWhenStopped(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.Cleanup = config.CleanupOnStop })
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.run("app", "exited", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantCNAMEs()
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
}

func TestCleanupNeverKeepsRecordsUntilPolicyChanges(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.Cleanup = config.CleanupNever })
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
	h.wantOwned("app.example.com")

	// A new container may take over the ownerless record, even with a new target.
	h.run("app2", "running", on, "dockhole.name=app.example.com", "dockhole.target=docker-host-2.example.com")
	h.sync("app2")
	h.wantCNAMEs("app.example.com,docker-host-2.example.com")
	delete(h.dk.containers, "app2")
	h.sync("app2")

	// Switching the policy cleans up ownerless records on the next full reconcile.
	h.cfg.Cleanup = config.CleanupOnRemove
	h.reconcile()
	h.wantCNAMEs()
	h.wantOwned()
}

func TestExistingMatchingRecordIsNotAdoptedByDefault(t *testing.T) {
	h := newHarness(t)
	h.ph.cnames = []string{"app.example.com,docker-host-1.example.com"}
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantOwned()
	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
}

func TestAdoptExistingTakesOverAndCleansUp(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.AdoptExisting = true })
	h.ph.cnames = []string{"App.Example.com,docker-host-1.example.com"} // case differs
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantOwned("app.example.com")
	if len(h.ph.writes) != 0 {
		t.Fatalf("adopting wrote %q", h.ph.writes)
	}
	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantCNAMEs()
	if !slices.Equal(h.ph.writes, []string{"-App.Example.com,docker-host-1.example.com"}) {
		t.Fatalf("writes = %q; the stored spelling must be deleted", h.ph.writes)
	}
}

func TestConflictSkipLeavesExistingRecord(t *testing.T) {
	h := newHarness(t)
	h.ph.hosts = []string{"192.0.2.50 app.example.com"}
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.reconcile()
	h.wantHosts("192.0.2.50 app.example.com")
	h.wantCNAMEs()
	h.wantOwned()
}

func TestConflictOverwriteReplacesAndRestores(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.OnConflict = config.ConflictOverwrite })
	h.ph.hosts = []string{"192.0.2.50 app.example.com other.example.com"}
	h.ph.cnames = []string{"app.example.com,elsewhere.example.com"}
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantHosts("192.0.2.50 other.example.com")
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")

	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantHosts("192.0.2.50 app.example.com other.example.com")
	h.wantCNAMEs("app.example.com,elsewhere.example.com")
	h.wantOwned()
}

func TestARecordsWithHostIPs(t *testing.T) {
	h := newHarness(t, func(c *config.Config) {
		c.RecordType = config.TypeA
		c.HostIPs = []netip.Addr{netip.MustParseAddr("2001:db8::10"), netip.MustParseAddr("192.0.2.10")}
	})
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantHosts("192.0.2.10 app.example.com", "2001:db8::10 app.example.com")
	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantHosts()
}

func TestTargetAndTypeOverrides(t *testing.T) {
	h := newHarness(t)
	h.run("cn", "running", on, "dockhole.name=cn.example.com", "dockhole.target=docker-host-2.example.com.")
	h.run("a", "running", on, "dockhole.name=a.example.com", "dockhole.type=a", "dockhole.target=192.0.2.20")
	h.run("noaddr", "running", on, "dockhole.name=noaddr.example.com", "dockhole.type=a")
	h.run("badtype", "running", on, "dockhole.name=bad.example.com", "dockhole.type=mx")
	h.reconcile()
	h.wantCNAMEs("cn.example.com,docker-host-2.example.com")
	h.wantHosts("192.0.2.20 a.example.com")
}

func TestSelfCNAMEIsSkipped(t *testing.T) {
	h := newHarness(t)
	h.run("app", "running", on, "dockhole.name=docker-host-1.example.com,app.example.com")
	h.sync("app")
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
}

func TestNameSources(t *testing.T) {
	rule := "traefik.http.routers.app.rule=Host(`app.example.com`) || Host(`app.internal.example.com`)"
	cases := []struct {
		source  string
		domains []string
		labels  []string
		want    []string
	}{
		{config.SourceLabel, nil, []string{rule}, nil},
		{config.SourceTraefik, nil, []string{rule, "dockhole.name=label.example.com"},
			[]string{"app.example.com,docker-host-1.example.com", "app.internal.example.com,docker-host-1.example.com"}},
		{config.SourceTraefik, []string{"internal.example.com"}, []string{rule},
			[]string{"app.internal.example.com,docker-host-1.example.com"}},
		{config.SourceBoth, nil, []string{rule, "dockhole.name=label.example.com"},
			[]string{"label.example.com,docker-host-1.example.com"}},
		{config.SourceBoth, []string{"internal.example.com"}, []string{rule},
			[]string{"app.internal.example.com,docker-host-1.example.com"}},
	}
	for _, tc := range cases {
		t.Run(tc.source+"/"+strings.Join(tc.domains, ","), func(t *testing.T) {
			h := newHarness(t, func(c *config.Config) { c.NameSource = tc.source; c.TraefikDomains = tc.domains })
			h.run("app", "running", append([]string{on}, tc.labels...)...)
			h.sync("app")
			h.wantCNAMEs(tc.want...)
		})
	}
}

func TestSharedNameIsDeletedWithLastOwner(t *testing.T) {
	h := newHarness(t)
	h.run("a", "running", on, "dockhole.name=app.example.com")
	h.run("b", "running", on, "dockhole.name=app.example.com")
	h.reconcile()
	delete(h.dk.containers, "a")
	h.sync("a")
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
	delete(h.dk.containers, "b")
	h.sync("b")
	h.wantCNAMEs()
}

func TestSecondContainerWithOtherTargetIsSkipped(t *testing.T) {
	h := newHarness(t)
	h.run("a", "running", on, "dockhole.name=app.example.com")
	h.sync("a")
	h.run("b", "running", on, "dockhole.name=app.example.com", "dockhole.target=docker-host-2.example.com")
	h.sync("b")
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
	if _, ok := h.st.Records["app.example.com"].Owners["b"]; ok {
		t.Fatal("b must not become an owner")
	}
}

func TestRestoresRecordDeletedOutsideDockhole(t *testing.T) {
	h := newHarness(t)
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.ph.cnames = nil
	h.reconcile()
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
}

func TestFullReconcileCleansUpContainersRemovedWhileDown(t *testing.T) {
	h := newHarness(t)
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	delete(h.dk.containers, "app") // no event seen
	h.reconcile()
	h.wantCNAMEs()
}

func TestSyncContainersTouchesOnlyThoseContainers(t *testing.T) {
	h := newHarness(t)
	h.run("a", "running", on, "dockhole.name=a.example.com")
	h.run("b", "running", on, "dockhole.name=b.example.com")
	h.sync("a")
	h.wantCNAMEs("a.example.com,docker-host-1.example.com")
}

func TestDryRunWritesNothing(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.DryRun = true })
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.reconcile()
	if len(h.ph.writes) != 0 {
		t.Fatalf("dry run wrote %q", h.ph.writes)
	}
	reloaded, err := state.Load(h.cfg.StateFile, h.cfg.PiholeURL, func(string) {})
	if err != nil || len(reloaded.Records) != 0 {
		t.Fatalf("dry run saved state: %v %v", reloaded, err)
	}
}

// wantLog checks what was logged since the last check: every line in want
// appears, and none in reject.
func (h *harness) wantLog(want, reject []string) {
	h.t.Helper()
	got := h.logs.take()
	for _, w := range want {
		if !strings.Contains(got, w) {
			h.t.Errorf("log lacks %q:\n%s", w, got)
		}
	}
	for _, r := range reject {
		if strings.Contains(got, r) {
			h.t.Errorf("log has %q:\n%s", r, got)
		}
	}
}

// A dry run logs what it would add and delete, never that it created or
// deleted anything.
var changeLines = []string{"created record", "deleted record", "updated record", "restored record", "adopted existing record", "overwrote", "removed entries"}

func TestDryRunLogsOnlyWouldLines(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.DryRun = true })
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantLog([]string{`msg="dry run: would add" array=dns/cnameRecords entry=app.example.com,docker-host-1.example.com`}, changeLines)

	// A later sync sees the would-be record, as a real run would see the
	// written one: nothing to add again.
	h.sync("app")
	h.wantLog(nil, append([]string{"would add"}, changeLines...))

	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantLog([]string{`msg="dry run: would delete" array=dns/cnameRecords entry=app.example.com,docker-host-1.example.com`}, changeLines)

	// After the would-delete, a new container wants the name afresh.
	h.run("app2", "running", on, "dockhole.name=app.example.com")
	h.sync("app2")
	h.wantLog([]string{"would add"}, changeLines)
	if len(h.ph.writes) != 0 {
		t.Fatalf("dry run wrote %q", h.ph.writes)
	}
}

func TestDryRunWouldDeleteExistingEntry(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.DryRun = true; c.OnConflict = config.ConflictOverwrite })
	h.ph.cnames = []string{"app.example.com,elsewhere.example.com"}
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantLog([]string{"would delete", "app.example.com,elsewhere.example.com", "would add"}, changeLines)
	// The overwritten entry stays deleted in the dry-run view.
	h.sync("app")
	h.wantLog(nil, append([]string{"would add", "would delete"}, changeLines...))
}

// view returns the Pi-hole the next sync will see.
func (h *harness) view() *pihole.Records {
	h.t.Helper()
	b, err := h.eng.begin(context.Background())
	if err != nil {
		h.t.Fatal(err)
	}
	return b.recs
}

// Someone adds the entry a dry run would add. Removing the container then
// would delete it, and the next sync must not see it.
func TestDryRunEntryAddedOutsideDockhole(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.DryRun = true })
	entry := pihole.CNAMEEntry("app.example.com", "docker-host-1.example.com")
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.ph.cnames = []string{entry.Raw}
	h.view()
	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantLog([]string{"would delete"}, changeLines)
	if _, ok := h.view().Find(entry); ok {
		t.Fatal("next sync still sees the entry dry run would delete")
	}
}

// Someone deletes an entry a dry run would delete (one it overwrote).
// Restoring it on removal would add it back, and the next sync must see it.
func TestDryRunEntryDeletedOutsideDockhole(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.DryRun = true; c.OnConflict = config.ConflictOverwrite })
	foreign := pihole.CNAMEEntry("app.example.com", "elsewhere.example.com")
	h.ph.cnames = []string{foreign.Raw}
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.ph.cnames = nil
	h.view()
	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantLog([]string{"would add", foreign.Raw}, changeLines)
	if _, ok := h.view().Find(foreign); !ok {
		t.Fatal("next sync lost the entry dry run would restore")
	}
}

func TestDryRunWouldAdopt(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.DryRun = true; c.AdoptExisting = true })
	h.ph.cnames = []string{"app.example.com,docker-host-1.example.com"}
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantLog([]string{"dry run: would adopt existing record"}, changeLines)
}

func TestRealRunLogsChanges(t *testing.T) {
	h := newHarness(t)
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	h.wantLog([]string{"created record"}, []string{"dry run"})
	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantLog([]string{"deleted record"}, []string{"dry run"})
}

func TestStateIsPersisted(t *testing.T) {
	h := newHarness(t)
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.sync("app")
	reloaded, err := state.Load(h.cfg.StateFile, h.cfg.PiholeURL, func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	r := reloaded.Records["app.example.com"]
	if r == nil || r.Owners["app"] != "app" || len(r.Entries) != 1 {
		t.Fatalf("reloaded record = %+v", r)
	}
}

func TestTransientErrorIsReturned(t *testing.T) {
	h := newHarness(t)
	h.ph.failWith = io.ErrUnexpectedEOF
	h.run("app", "running", on, "dockhole.name=app.example.com")
	if err := h.eng.ReconcileAll(context.Background()); err == nil {
		t.Fatal("want an error to retry")
	}
}

func TestRejectedWriteDoesNotBlockOthers(t *testing.T) {
	h := newHarness(t)
	h.ph.rejectAdd = "a.example.com,docker-host-1.example.com"
	h.run("a", "running", on, "dockhole.name=a.example.com")
	h.run("b", "running", on, "dockhole.name=b.example.com")
	h.reconcile()
	h.wantCNAMEs("b.example.com,docker-host-1.example.com")
	h.wantOwned("b.example.com")
}

func TestIsPermanent(t *testing.T) {
	for status, want := range map[int]bool{400: true, 404: true, 401: false, 429: false, 500: false} {
		if got := IsPermanent(&pihole.APIError{Status: status}); got != want {
			t.Errorf("IsPermanent(%d) = %v", status, got)
		}
	}
	if IsPermanent(io.EOF) {
		t.Error("network errors are transient")
	}
}

// ── recreated containers ───────────────────────────────────────────────────

const appName = "dockhole.name=app.example.com"

// clock fakes the engine's time and returns a function that moves it on.
func (h *harness) clock() func(time.Duration) {
	now := time.Date(2026, 1, 1, 4, 0, 0, 0, time.UTC)
	h.eng.now = func() time.Time { return now }
	return func(d time.Duration) { now = now.Add(d) }
}

// recreate replaces container from with to, both asking for app.example.com.
func (h *harness) recreate(from, to string, labels ...string) {
	delete(h.dk.containers, from)
	h.run(to, "running", append([]string{on, appName}, labels...)...)
}

func (h *harness) wantNoWritesSince(n int) {
	h.t.Helper()
	if got := h.ph.writes[n:]; len(got) != 0 {
		h.t.Fatalf("recreate wrote %q", got)
	}
}

func TestRecreateInOneRoundKeepsRecord(t *testing.T) {
	// Container IDs sort either way round; both orders must keep the record,
	// also without a delay.
	for _, order := range [][]string{{"a-old", "b-new"}, {"b-new", "a-old"}} {
		h := newHarness(t)
		h.run("a-old", "running", on, appName)
		h.sync("a-old")
		n := len(h.ph.writes)
		h.recreate("a-old", "b-new")
		h.sync(order...)
		h.wantNoWritesSince(n)
		h.wantCNAMEs("app.example.com,docker-host-1.example.com")
		h.wantOwned("app.example.com")
		if r := h.st.Records["app.example.com"]; len(r.Owners) != 1 || r.Owners["b-new"] == "" || !r.Released.IsZero() {
			t.Fatalf("order %v: record = %+v", order, r)
		}
	}
}

func TestRecreateAcrossRoundsKeepsRecord(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.CleanupDelay = 30 * time.Second })
	advance := h.clock()
	h.run("old", "running", on, appName)
	h.sync("old")
	n := len(h.ph.writes)

	delete(h.dk.containers, "old")
	h.sync("old")
	h.wantNoWritesSince(n)
	h.wantLog([]string{"deleting it unless a container claims the name first"}, []string{"deleted record"})
	if next, ok := h.eng.NextCleanup(); !ok || !next.Equal(h.eng.now().Add(30*time.Second)) {
		t.Fatalf("NextCleanup = %v %v", next, ok)
	}

	advance(5 * time.Second)
	h.recreate("old", "new")
	h.sync("new")
	h.wantNoWritesSince(n)
	h.wantLog([]string{"kept record"}, []string{"deleted record", "created record"})
	if _, ok := h.eng.NextCleanup(); ok {
		t.Fatal("record still due for deletion after a container claimed it")
	}
	advance(time.Minute)
	if err := h.eng.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
}

func TestReleasedRecordDeletedAfterDelay(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.CleanupDelay = 30 * time.Second })
	advance := h.clock()
	h.run("app", "running", on, appName)
	h.sync("app")
	delete(h.dk.containers, "app")
	h.sync("app")

	reloaded, err := state.Load(h.cfg.StateFile, h.cfg.PiholeURL, func(string) {})
	if err != nil || reloaded.Records["app.example.com"].Released.IsZero() {
		t.Fatalf("release not saved: %+v %v", reloaded.Records["app.example.com"], err)
	}

	advance(29 * time.Second)
	if err := h.eng.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")

	advance(time.Second)
	if err := h.eng.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.wantCNAMEs()
	h.wantOwned()
	if _, ok := h.eng.NextCleanup(); ok {
		t.Fatal("nothing should be due")
	}
}

// A restart after the container was removed releases the record instead of
// deleting it at once, so a container started meanwhile can still claim it.
func TestReconcileReleasesGoneOwner(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.CleanupDelay = 30 * time.Second })
	advance := h.clock()
	h.run("app", "running", on, appName)
	h.sync("app")
	delete(h.dk.containers, "app")
	h.reconcile()
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
	advance(30 * time.Second)
	h.reconcile()
	h.wantCNAMEs()
}

// The new container asks for another target while the old one, stopped but
// not yet removed, still holds the name. Once the old one goes, the new one
// takes the name over in the same round.
func TestRecreateWithNewTargetTakesOver(t *testing.T) {
	h := newHarness(t)
	h.run("old", "running", on, appName, "dockhole.target=one.example.com")
	h.sync("old")
	h.run("old", "exited", on, appName, "dockhole.target=one.example.com")
	h.run("new", "running", on, appName, "dockhole.target=two.example.com")
	h.sync("old", "new")
	h.wantCNAMEs("app.example.com,one.example.com")

	delete(h.dk.containers, "old")
	h.sync("old")
	h.wantCNAMEs("app.example.com,two.example.com")
	if r := h.st.Records["app.example.com"]; r.Owners["new"] == "" || len(r.Owners) != 1 {
		t.Fatalf("record = %+v", r)
	}
	if len(h.eng.waiting) != 0 {
		t.Fatalf("waiting = %v", h.eng.waiting)
	}
}

// A hand-over that fails on a Pi-hole error is tried again by the retried
// round, although that round releases nothing new.
func TestHandOverSurvivesRetry(t *testing.T) {
	h := newHarness(t)
	h.run("old", "running", on, appName, "dockhole.target=one.example.com")
	h.sync("old")
	h.run("new", "running", on, appName, "dockhole.target=two.example.com")
	h.sync("new")

	delete(h.dk.containers, "old")
	h.ph.failAdd = io.ErrUnexpectedEOF
	if err := h.eng.SyncContainers(context.Background(), []string{"old"}); err == nil {
		t.Fatal("want an error to retry")
	}
	h.ph.failAdd = nil
	h.sync("old") // the runner retries the same containers
	h.wantCNAMEs("app.example.com,two.example.com")
	if r := h.st.Records["app.example.com"]; r == nil || r.Owners["new"] == "" {
		t.Fatalf("record = %+v", r)
	}
}

// Pi-hole rejecting the delete of a released record is retried after
// RETRY_INTERVAL, not on every tick.
func TestRejectedCleanupWaitsForRetryInterval(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.CleanupDelay = 30 * time.Second })
	advance := h.clock()
	h.run("app", "running", on, appName)
	h.sync("app")
	delete(h.dk.containers, "app")
	h.sync("app")
	h.ph.rejectDelete = true

	advance(30 * time.Second)
	sweep := func() {
		t.Helper()
		if err := h.eng.Sweep(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	sweep()
	h.wantOwned("app.example.com")
	if next, ok := h.eng.NextCleanup(); !ok || !next.Equal(h.eng.now().Add(h.cfg.RetryInterval)) {
		t.Fatalf("NextCleanup = %v %v, want now + RETRY_INTERVAL", next, ok)
	}
	reads := h.ph.readCount()
	sweep()
	if h.ph.readCount() != reads {
		t.Fatal("retried the rejected delete before RETRY_INTERVAL")
	}

	h.ph.rejectDelete = false
	advance(h.cfg.RetryInterval)
	sweep()
	h.wantCNAMEs()
	if len(h.eng.cleanupRetry) != 0 {
		t.Fatalf("cleanupRetry = %v", h.eng.cleanupRetry)
	}
}

// While work is queued, released records wait: the queued work may be the
// container that claims the name.
func TestCleanupWaitsForQueuedWork(t *testing.T) {
	h := newHarness(t)
	h.run("app", "running", on, appName)
	h.sync("app")
	r := NewRunner(h.eng)
	r.Enqueue("new")

	delete(h.dk.containers, "app")
	h.sync("app")
	h.wantOwned("app.example.com")
	if err := h.eng.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.wantOwned("app.example.com")

	h.recreate("app", "new")
	if err := r.round(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
	if rec := h.st.Records["app.example.com"]; rec.Owners["new"] == "" {
		t.Fatalf("record = %+v", rec)
	}
}
