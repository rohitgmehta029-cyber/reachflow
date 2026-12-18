// Command ingest consumes stage events from Kafka (and an HTTP endpoint) and
// starts or signals nudge workflows.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"go.temporal.io/sdk/client"

	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/ingest"
	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/nudge"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c, err := client.Dial(client.Options{
		HostPort:  env("TEMPORAL_ADDRESS", "localhost:7233"),
		Namespace: env("TEMPORAL_NAMESPACE", "default"),
		Logger:    log,
	})
	if err != nil {
		log.Error("connect to temporal", "error", err)
		os.Exit(1)
	}
	defer c.Close()

	h := &ingest.Handler{Orch: &ingest.Temporal{Client: c}}
	if path := env("POLICIES_FILE", "config/policies.json"); path != "" {
		policies, err := nudge.LoadPolicies(path)
		if err != nil {
			log.Error("load policies", "path", path, "error", err)
			os.Exit(1)
		}
		h.PolicyFor = policies.For
		log.Info("policies loaded", "path", path, "count", len(policies))
	}

	mux := http.NewServeMux()
	mux.Handle("POST /events", h.HTTPHandler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	srv := &http.Server{Addr: env("ADDR", ":8081"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "error", err)
			stop()
		}
	}()

	if brokers := os.Getenv("KAFKA_BROKERS"); brokers != "" {
		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers: strings.Split(brokers, ","),
			Topic:   env("KAFKA_TOPIC", "stage-events"),
			GroupID: env("KAFKA_GROUP", "nudge-ingest"),
		})
		defer reader.Close()
		consumer := &ingest.Consumer{Reader: reader, Handler: h, Log: log}
		go func() {
			if err := consumer.Run(ctx); err != nil {
				log.Error("consumer stopped", "error", err)
				stop()
			}
		}()
		log.Info("consuming", "brokers", brokers)
	} else {
		log.Warn("KAFKA_BROKERS not set; accepting events over HTTP only")
	}

	log.Info("listening", "addr", srv.Addr)
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
