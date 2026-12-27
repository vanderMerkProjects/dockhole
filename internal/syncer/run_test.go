package syncer

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"dockhole/internal/config"
)

func TestRunnerRetry(t *testing.T) {
	Debounce = time.Millisecond
	h := newHarness(t)
	h.cfg.RetryInterval = 20 * time.Millisecond
	h.run("app", "running", on, "dockhole.name=app.example.com")
	h.ph.setFail(io.ErrUnexpectedEOF)

	r := NewRunner(h.eng)
	var mu sync.Mutex
	var health []error
	r.Health = func(err error) { mu.Lock(); health = append(health, err); mu.Unlock() }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	r.EnqueueAll()

	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(health) >= 2 && health[len(health)-1] != nil })
	h.ph.setFail(nil)
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return health[len(health)-1] == nil && r.Idle() })
	cancel()
	<-done
	h.wantCNAMEs("app.example.com,docker-host-1.example.com")
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not reached")
}

func startRunner(t *testing.T, h *harness) *Runner {
	t.Helper()
	r := NewRunner(h.eng)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return r
}

// Events that keep arriving within Debounce of each other are one round.
func TestRunnerWaitsForQuiet(t *testing.T) {
	Debounce, DebounceMax = 50*time.Millisecond, 10*time.Second
	t.Cleanup(func() { Debounce, DebounceMax = time.Second, 10*time.Second })
	h := newHarness(t)
	h.run("app", "running", on, appName)
	r := startRunner(t, h)
	for range 8 {
		r.Enqueue("app")
		time.Sleep(15 * time.Millisecond)
	}
	waitFor(t, r.Idle)
	time.Sleep(2 * Debounce)
	if n := h.ph.readCount(); n != 1 {
		t.Fatalf("%d rounds, want 1", n)
	}
}

// DebounceMax ends the wait even while events keep coming.
func TestRunnerDebounceMax(t *testing.T) {
	Debounce, DebounceMax = 50*time.Millisecond, 60*time.Millisecond
	t.Cleanup(func() { Debounce, DebounceMax = time.Second, 10*time.Second })
	h := newHarness(t)
	h.run("app", "running", on, appName)
	r := startRunner(t, h)
	stop := time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(stop) {
		r.Enqueue("app")
		time.Sleep(10 * time.Millisecond)
	}
	if n := h.ph.readCount(); n < 2 {
		t.Fatalf("%d rounds while events kept coming, want several", n)
	}
}

// The runner deletes a released record by itself once CLEANUP_DELAY passes.
func TestRunnerDeletesAfterCleanupDelay(t *testing.T) {
	Debounce = time.Millisecond
	t.Cleanup(func() { Debounce = time.Second })
	h := newHarness(t, func(c *config.Config) { c.CleanupDelay = 100 * time.Millisecond })
	h.run("app", "running", on, appName)
	r := startRunner(t, h)
	r.Enqueue("app")
	waitFor(t, func() bool { return len(h.ph.cnameList()) == 1 })

	delete(h.dk.containers, "app")
	released := time.Now()
	r.Enqueue("app")
	waitFor(t, func() bool { return len(h.ph.cnameList()) == 0 })
	if waited := time.Since(released); waited < 100*time.Millisecond {
		t.Fatalf("deleted after %v, before CLEANUP_DELAY", waited)
	}
}

// A rejected cleanup does not make the runner spin.
func TestRunnerRejectedCleanupDoesNotSpin(t *testing.T) {
	Debounce = time.Millisecond
	t.Cleanup(func() { Debounce = time.Second })
	h := newHarness(t, func(c *config.Config) { c.CleanupDelay = time.Millisecond })
	h.run("app", "running", on, appName)
	r := startRunner(t, h)
	r.Enqueue("app")
	waitFor(t, func() bool { return len(h.ph.cnameList()) == 1 })

	h.ph.mu.Lock()
	h.ph.rejectDelete = true
	h.ph.mu.Unlock()
	delete(h.dk.containers, "app")
	reads := h.ph.readCount()
	r.Enqueue("app")
	time.Sleep(200 * time.Millisecond)
	if n := h.ph.readCount() - reads; n > 3 {
		t.Fatalf("%d Pi-hole reads in 200ms after a rejected delete", n)
	}
}
