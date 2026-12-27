// Command dockhole creates Pi-hole local DNS records from Docker container labels.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"
	_ "time/tzdata" // TZ works in a scratch image

	"dockhole/internal/config"
	"dockhole/internal/docker"
	"dockhole/internal/pihole"
	"dockhole/internal/state"
	"dockhole/internal/syncer"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "healthcheck":
			os.Exit(healthcheck())
		case "version", "--version", "-v":
			fmt.Println(version)
			return
		default:
			fmt.Fprintf(os.Stderr, "usage: dockhole [healthcheck|version]\n")
			os.Exit(2)
		}
	}
	if err := run(); err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		return fmt.Errorf("configuration:\n%w", err)
	}
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)

	st, err := state.Load(cfg.StateFile, cfg.PiholeURL, func(msg string) { log.Warn(msg) })
	if err != nil {
		return err
	}
	dk, err := docker.New(cfg.DockerHost)
	if err != nil {
		return err
	}
	ph := pihole.New(cfg.PiholeURL, cfg.PiholePassword, cfg.PiholeInsecureTLS, cfg.PiholeTimeout)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("dockhole starting",
		"version", version,
		"pihole", cfg.PiholeURL,
		"record_type", cfg.RecordType,
		"host_record", cfg.HostRecord,
		"name_source", cfg.NameSource,
		"label_prefix", cfg.LabelPrefix,
		"cleanup", cfg.Cleanup,
		"cleanup_delay", cfg.CleanupDelay.String(),
		"on_conflict", cfg.OnConflict,
		"adopt_existing", cfg.AdoptExisting,
		"dry_run", cfg.DryRun,
		"owned_records", len(st.Records))

	health := healthWriter(healthPath(cfg.StateFile), log)
	eng := syncer.New(cfg, dk, ph, st, log)
	runner := syncer.NewRunner(eng)
	runner.Health = health

	// Subscribe to events before the first reconcile, so nothing that
	// happens in between is missed.
	go followEvents(ctx, dk, runner, cfg, log)
	if cfg.ReconcileOnStart {
		runner.EnqueueAll()
	}
	runner.Run(ctx)

	logoutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ph.Logout(logoutCtx)
	log.Info("dockhole stopped")
	return nil
}

// followEvents feeds container events to the runner, reconnecting with
// Docker's since= so events during a reconnect are replayed.
func followEvents(ctx context.Context, dk *docker.Client, runner *syncer.Runner, cfg *config.Config, log *slog.Logger) {
	var since int64
	connected := false
	for ctx.Err() == nil {
		if err := dk.Ping(ctx); err != nil {
			if connected || since == 0 {
				log.Warn("Docker is not reachable; retrying", "docker_host", cfg.DockerHost, "error", err, "retry_in", cfg.RetryInterval.String())
			}
			connected = false
			sleep(ctx, cfg.RetryInterval)
			continue
		}
		if !connected {
			log.Info("following Docker events", "docker_host", cfg.DockerHost)
		}
		connected = true
		if since == 0 {
			since = time.Now().UnixNano()
		}
		err := dk.Events(ctx, since, func(ev docker.Event) {
			log.Debug("container event", "action", ev.Action, "id", ev.ID)
			if ev.TimeNano > since {
				since = ev.TimeNano
			}
			runner.Enqueue(ev.ID)
		})
		if ctx.Err() != nil {
			return
		}
		log.Warn("Docker event stream ended; reconnecting", "error", err)
		sleep(ctx, 2*time.Second)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// ── Health ────────────────────────────────────────────────────────────────
//
// The engine records its status in a small file next to the state file; the
// healthcheck subcommand reads it. Unhealthy means the last round failed and
// is waiting for a retry (usually: Pi-hole unreachable), or the process has
// stopped updating the file.

type healthStatus struct {
	Time  time.Time `json:"time"`
	OK    bool      `json:"ok"`
	Error string    `json:"error,omitempty"`
}

const healthMaxAge = 2 * time.Minute

func healthPath(stateFile string) string {
	return filepath.Join(filepath.Dir(stateFile), ".dockhole-health")
}

// healthWriter returns the runner's Health callback. It also refreshes the
// file every 30 seconds so an idle but healthy process stays healthy.
func healthWriter(path string, log *slog.Logger) func(error) {
	var mu sync.Mutex
	var last error
	changed := make(chan struct{}, 1)
	go func() {
		write := func() {
			mu.Lock()
			s := healthStatus{Time: time.Now().UTC(), OK: last == nil}
			if last != nil {
				s.Error = last.Error()
			}
			mu.Unlock()
			data, _ := json.Marshal(s)
			tmp := path + ".tmp"
			if err := os.WriteFile(tmp, data, 0o644); err == nil {
				err = os.Rename(tmp, path)
				if err != nil {
					log.Debug("writing health file", "error", err)
				}
			} else {
				log.Debug("writing health file", "error", err)
			}
		}
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-changed:
			case <-t.C:
			}
			write()
		}
	}()
	return func(err error) {
		mu.Lock()
		last = err
		mu.Unlock()
		select {
		case changed <- struct{}{}:
		default:
		}
	}
}

func healthcheck() int {
	stateFile := "/data/state.json"
	if v, ok := os.LookupEnv("STATE_FILE"); ok && v != "" {
		stateFile = v
	}
	data, err := os.ReadFile(healthPath(stateFile))
	if err != nil {
		fmt.Fprintln(os.Stderr, "unhealthy: no health file yet:", errors.Unwrap(err))
		return 1
	}
	var s healthStatus
	if err := json.Unmarshal(data, &s); err != nil {
		fmt.Fprintln(os.Stderr, "unhealthy: unreadable health file")
		return 1
	}
	if age := time.Since(s.Time); age > healthMaxAge {
		fmt.Fprintf(os.Stderr, "unhealthy: no status update for %s\n", age.Round(time.Second))
		return 1
	}
	if !s.OK {
		fmt.Fprintln(os.Stderr, "unhealthy:", s.Error)
		return 1
	}
	fmt.Println("healthy")
	return 0
}
