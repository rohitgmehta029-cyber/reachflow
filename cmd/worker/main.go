// Command worker runs the nudge workflow and activities against a Temporal
// server. Each channel uses a real provider when its keys are set in the
// environment (see .env.example) and a logging mock otherwise.
package main

import (
	"log/slog"
	"os"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/channel"
	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/workflow"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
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

	router, err := channel.FromEnv(os.Getenv, log)
	if err != nil {
		log.Error("channel config", "error", err)
		os.Exit(1)
	}
	w := worker.New(c, workflow.TaskQueue, worker.Options{})
	w.RegisterWorkflow(workflow.NudgeWorkflow)
	w.RegisterActivity(&workflow.Activities{Sender: router})

	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
