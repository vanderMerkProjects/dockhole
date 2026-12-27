package syncer

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"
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
