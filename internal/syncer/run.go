package syncer

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"
)

// Debounce is how long Run waits after an event for more to arrive, so a
// stack starting ten containers costs one round of Pi-hole reads.
var Debounce = time.Second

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
	return &Runner{eng: eng, pending: map[string]struct{}{}, wake: make(chan struct{}, 1), Health: func(error) {}}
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
		case <-r.wake:
			if retry != nil {
				// A retry is already scheduled; the new work waits for it.
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(Debounce):
			}
		}

		if err := r.round(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			r.eng.log.Warn("sync failed; will retry", "error", err, "retry_in", cfg.RetryInterval.String())
			r.Health(err)
			retry = time.After(cfg.RetryInterval)
			continue
		}
		r.Health(nil)
	}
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
	if full {
		err = r.eng.ReconcileAll(ctx)
	} else {
		err = r.eng.SyncContainers(ctx, ids)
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
func (r *Runner) Idle() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.full && len(r.pending) == 0
}
