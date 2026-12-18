// Command demo serves the scheduling rules over HTTP with no Temporal or
// Kafka, so the project can run on a free host. It listens on $PORT.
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

	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/demo"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	addr := ":8080"
	if p := os.Getenv("PORT"); p != "" {
		addr = ":" + p
	}
	s := &demo.Server{Now: time.Now, Source: "https://github.com/rohitgmehta029-cyber/event-nudge-orchestrator"}
	srv := &http.Server{Addr: addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server", "error", err)
			stop()
		}
	}()
	log.Info("demo listening", "addr", addr)
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
