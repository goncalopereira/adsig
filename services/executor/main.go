package main

import (
	"context"
	"database/sql"
	"errors"
	"github.com/automata-tech/distributed-systems-interview/services/common/bus"
	"github.com/automata-tech/distributed-systems-interview/services/common/config"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/lib/pq"
	"github.com/nats-io/nats.go"

	"github.com/automata-tech/distributed-systems-interview/services/common/storage"
)

func main() {
	if err := ValidateRetryWait(); err != nil {
		log.Fatal(err)
	}
	if err := bus.ValidateAckWait(); err != nil {
		log.Fatal(err)
	}
	env, err := config.Require("DATABASE_URL", "NATS_URL", "S3_ENDPOINT", "S3_BUCKET")
	if err != nil {
		log.Fatal(err)
	}
	databaseURL := env["DATABASE_URL"]
	natsURL := env["NATS_URL"]
	s3Endpoint := env["S3_ENDPOINT"]
	s3Bucket := env["S3_BUCKET"]
	workflowsPath := os.Getenv("WORKFLOWS_FILE")
	if workflowsPath == "" {
		workflowsPath = "/app/config/workflows.yaml"
	}

	// Fail fast if the definitions are broken, rather than at the first run.
	set, err := LoadWorkflows(workflowsPath)
	if err != nil {
		log.Fatalf("load workflows: %v", err)
	}
	log.Printf("loaded %d workflow(s), default %q", len(set.Names()), set.Default())

	db, err := sql.Open("postgres", databaseURL)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	defer func() { _ = db.Close() }()
	if err := db.Ping(); err != nil {
		log.Fatalf("ping database: %v", err)
	}

	nc, err := nats.Connect(natsURL, nats.MaxReconnects(-1), nats.ReconnectWait(time.Second))
	if err != nil {
		log.Fatalf("connect nats %s: %v", natsURL, err)
	}
	defer nc.Close()

	st, err := storage.New(s3Endpoint, s3Bucket)
	if err != nil {
		log.Fatalf("object storage: %v", err)
	}
	if err := st.EnsureBucket(context.Background()); err != nil {
		log.Fatalf("object storage: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	executor := NewExecutor(db, nc, st)
	if err := executor.Start(ctx); err != nil {
		log.Fatalf("executor start: %v", err)
	}
	defer executor.Close()

	api := &API{executor: executor, workflowsPath: workflowsPath}
	mux := http.NewServeMux()
	mux.Handle("/graphql", NewGraphQLHandler(NewResolver(executor, workflowsPath)))
	mux.Handle("/", api.Routes())
	srv := &http.Server{
		Addr:              ":5001",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	// Shutdown returns once in-flight requests have finished. Wait for it, so
	// that the deferred closes do not pull the database and NATS from under them.
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			log.Printf("http shutdown: %v", err)
		}
	}()

	log.Printf("executor ready on :5001")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("http: %v", err)
	}
	<-stopped
}
