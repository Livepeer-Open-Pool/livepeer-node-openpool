// openpool-edge is what members' machines connect to in a region whose
// orchestrator is an unmodified livepeer/node. It holds their tunnels and
// asks the pool service who may join. See docs/architecture.md.
//
// docs/edge.md says what it does and how it is set up.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Livepeer-Open-Pool/pool/internal/edge"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("openpool-edge stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := edge.ConfigFromEnv()
	if err != nil {
		return err
	}
	admitter, err := edge.NewWebhookAdmitter(cfg.AdmitURL, cfg.PoolSecret, cfg.AdmitTimeout)
	if err != nil {
		return err
	}
	var round edge.RoundSource
	if cfg.NodeMetricsURL != "" {
		if round, err = edge.NodeRound(cfg.NodeMetricsURL); err != nil {
			return err
		}
	}
	// Events are what a member's earnings are booked from.
	var publisher edge.Publisher = logOnly{log}
	if len(cfg.Kafka.Brokers) > 0 {
		kafka, err := edge.NewKafkaPublisher(cfg.Kafka)
		if err != nil {
			return err
		}
		defer kafka.Close()
		publisher = kafka
	} else {
		log.Warn("no Kafka: events are written to this log and nowhere else, so nothing a runner earns is recorded")
	}
	events := edge.NewEmitter(publisher, cfg.OrchAddress, round, log)
	registry, err := edge.NewRegistry(edge.Options{
		Admitter:          admitter,
		Events:            events,
		PublicURL:         cfg.PublicURL,
		OrchAddress:       cfg.OrchAddress,
		PoolSecret:        cfg.PoolSecret,
		HeartbeatInterval: cfg.HeartbeatInterval,
		HeartbeatTTL:      cfg.HeartbeatTTL,
		Logger:            log,
	})
	if err != nil {
		return err
	}

	registrar, err := edge.NewRegistrar(registry, edge.NodeOptions{
		URL:             cfg.NodeURL,
		PublicURL:       cfg.NodePublicURL,
		BootstrapSecret: cfg.BootstrapSecret,
		RunnerBaseURL:   cfg.RunnerURL,
		Version:         "openpool-edge",
		Logger:          log,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go registry.Run(ctx.Done())
	// Events outlive the rest by a moment: what is queued when the edge is
	// told to stop is still published.
	eventsCtx, stopEvents := context.WithCancel(context.Background())
	defer stopEvents()
	published := make(chan struct{})
	go func() {
		defer close(published)
		events.Run(eventsCtx)
	}()
	// It unregisters from the node when ctx ends, which run waits for below.
	withdrawn := make(chan struct{})
	go func() {
		defer close(withdrawn)
		registrar.Run(ctx)
	}()

	public := &http.Server{Addr: cfg.Listen, Handler: registry.PublicHandler(), ReadHeaderTimeout: 10 * time.Second}
	runners := &http.Server{Addr: cfg.RunnerListen, Handler: registry.RunnerHandler(), ReadHeaderTimeout: 10 * time.Second}
	admin := &http.Server{Addr: cfg.AdminListen, Handler: registry.AdminHandler(round), ReadHeaderTimeout: 10 * time.Second}
	failed := make(chan error, 3)
	for _, server := range []*http.Server{public, runners, admin} {
		go func() {
			if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		}()
	}
	log.Info("openpool-edge listening", "members", cfg.Listen, "runners", cfg.RunnerListen, "admin", cfg.AdminListen, "admit", cfg.AdmitURL, "node", cfg.NodeURL)

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	// The node is told first, so that it stops sending work here. Tunnels are
	// long-lived connections a graceful shutdown would wait on for ever: end
	// them, then stop.
	stop()
	<-withdrawn
	registry.Close()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = public.Shutdown(shutdown)
	_ = runners.Shutdown(shutdown)
	_ = admin.Shutdown(shutdown)
	stopEvents()
	<-published
	return nil
}

// logOnly is where events go when there is no Kafka: the log, whole, from
// where they can be uploaded to the pool service by hand.
type logOnly struct{ log *slog.Logger }

func (l logOnly) Publish(_ context.Context, _ string, value []byte) error {
	l.log.Info("event", "event", string(value))
	return nil
}
