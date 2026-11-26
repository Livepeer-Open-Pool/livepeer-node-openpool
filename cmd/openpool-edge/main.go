// openpool-edge is what members' machines connect to in a region whose
// orchestrator is an unmodified livepeer/node. It holds their tunnels and
// asks the pool service who may join. See docs/architecture.md.
//
// This is the first part of it. It does not yet register runners with the
// node, take the pool service's commands, or report sessions: those are the
// steps after it in MIGRATION-PLAN.md.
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
	registry, err := edge.NewRegistry(edge.Options{
		Admitter:          admitter,
		PublicURL:         cfg.PublicURL,
		OrchAddress:       cfg.OrchAddress,
		HeartbeatInterval: cfg.HeartbeatInterval,
		HeartbeatTTL:      cfg.HeartbeatTTL,
		Logger:            log,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go registry.Run(ctx.Done())

	public := &http.Server{Addr: cfg.Listen, Handler: registry.PublicHandler(), ReadHeaderTimeout: 10 * time.Second}
	runners := &http.Server{Addr: cfg.RunnerListen, Handler: registry.RunnerHandler(), ReadHeaderTimeout: 10 * time.Second}
	failed := make(chan error, 2)
	for _, server := range []*http.Server{public, runners} {
		go func() {
			if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		}()
	}
	log.Info("openpool-edge listening", "members", cfg.Listen, "runners", cfg.RunnerListen, "admit", cfg.AdmitURL)

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	// Tunnels are long-lived connections a graceful shutdown would wait on
	// for ever: end them, then stop.
	registry.Close()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = public.Shutdown(shutdown)
	_ = runners.Shutdown(shutdown)
	return nil
}
