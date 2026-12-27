package syncer

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"
)

// Debounce is how long Run waits for events to stop arriving before it
// syncs, so a stack starting ten containers, or a container being recreated,
// costs one round. DebounceMax caps the wait while events keep coming.
var (
	Debounce    = time.Second
	DebounceMax = 10 * time.Second
)

// Runner queues work for an Engine and runs it on one goroutine, retrying
// failures after RETRY_INTERVAL.
type Runner struct {
	eng *Engine

	mu      sync.Mutex
	pending map[string]struct{}
	full    bool
	wake    chan struct{}

	// Health is called after every round with the error that is holding up
	// work, or nil when nothing is waiting for a retry.
	Health func(err error)
}

// NewRunner returns a runner. Call Enqueue or EnqueueAll, then Run.
func NewRunner(eng *Engine) *Runner {
	r := &Runner{eng: eng, pending: map[string]struct{}{}, wake: make(chan struct{}, 1), Health: func(error) {}}
	eng.holdCleanup = r.queued
	return r
}

// queued reports whether work is waiting for the next round.
func (r *Runner) queued() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.full || len(r.pending) > 0
}

// Enqueue schedules a sync of one container. Safe for concurrent use.
func (r *Runner) Enqueue(id string) {
	r.mu.Lock()
	r.pending[id] = struct{}{}
	r.mu.Unlock()
	r.signal()
}

// EnqueueAll schedules a full reconcile. Safe for concurrent use.
func (r *Runner) EnqueueAll() {
	r.mu.Lock()
	r.full = true
	r.mu.Unlock()
	r.signal()
}

func (r *Runner) signal() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Run processes queued work until ctx ends.
func (r *Runner) Run(ctx context.Context) {
	cfg := r.eng.cfg
	var tick <-chan time.Time
	if cfg.ReconcileInterval > 0 {
		t := time.NewTicker(cfg.ReconcileInterval)
		defer t.Stop()
		tick = t.C
	}
	var retry <-chan time.Time
	cleanup := r.cleanupTimer()
	r.Health(nil)

	for {
		select {
		case <-ctx.Done():
			return
		case <-tick:
			r.EnqueueAll()
			continue
		case <-retry:
			retry = nil
		case <-cleanup:
			cleanup = nil
			if retry != nil {
				continue
			}
		case <-r.wake:
			if retry != nil {
				// A retry is already scheduled; the new work waits for it.
				continue
			}
			if !r.quiet(ctx) {
				return
			}
		}

		if err := r.round(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			r.eng.log.Warn("sync failed; will retry", "error", err, "retry_in", cfg.RetryInterval.String())
			r.Health(err)
			retry = time.After(cfg.RetryInterval)
			cleanup = r.cleanupTimer()
			continue
		}
		r.Health(nil)
		cleanup = r.cleanupTimer()
	}
}

// quiet waits until no event has arrived for Debounce, or DebounceMax has
// passed. It returns false when ctx ends.
func (r *Runner) quiet(ctx context.Context) bool {
	settle := time.NewTimer(Debounce)
	defer settle.Stop()
	limit := time.NewTimer(DebounceMax)
	defer limit.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-r.wake:
			settle.Reset(Debounce)
		case <-settle.C:
			return true
		case <-limit.C:
			return true
		}
	}
}

// cleanupTimer fires when the next released record is due for deletion.
func (r *Runner) cleanupTimer() <-chan time.Time {
	next, ok := r.eng.NextCleanup()
	if !ok {
		return nil
	}
	return time.After(max(time.Until(next), 0))
}

// round runs everything queued. On failure the work is queued again.
func (r *Runner) round(ctx context.Context) error {
	r.mu.Lock()
	full := r.full
	ids := slices.Sorted(maps.Keys(r.pending))
	r.full = false
	r.pending = map[string]struct{}{}
	r.mu.Unlock()

	var err error
	switch {
	case full:
		err = r.eng.ReconcileAll(ctx)
	case len(ids) > 0:
		err = r.eng.SyncContainers(ctx, ids)
	default:
		err = r.eng.Sweep(ctx)
	}
	if err != nil {
		r.mu.Lock()
		r.full = r.full || full
		for _, id := range ids {
			r.pending[id] = struct{}{}
		}
		r.mu.Unlock()
	}
	return err
}

// Idle reports whether no work is queued (for tests).
func (r *Runner) Idle() bool { return !r.queued() }
