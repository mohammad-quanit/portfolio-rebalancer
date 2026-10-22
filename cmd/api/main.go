package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"portfolio-rebalancer/internal/config"
	"portfolio-rebalancer/internal/handlers"
	"portfolio-rebalancer/internal/kafka"
	"portfolio-rebalancer/internal/services"
	"portfolio-rebalancer/internal/storage"
)

func main() {
	cfg, err := config.Load(config.DefaultPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	if err := storage.InitElastic(cfg.Elasticsearch); err != nil {
		log.Fatalf("Failed to initialize Elasticsearch: %v", err)
	}
	if err := kafka.InitKafka(cfg.Kafka); err != nil {
		log.Fatalf("Failed to initialize Kafka: %v", err)
	}

	// context intercepted by OS interrupt/termination signals
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Start background Kafka consumer with the cancellable context
	if err := kafka.ConsumeMessage(ctx, func(key string, payload []byte) error {
		return services.ProcessRebalanceEvent(ctx, payload)
	}); err != nil {
		log.Fatalf("Failed to start Kafka consumer: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/portfolio", handlers.HandlePortfolio)
	mux.HandleFunc("/rebalance", handlers.HandleRebalance)
	mux.HandleFunc("/ping", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("pong"))
	})

	server := &http.Server{
		Addr:         ":8080",
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Run HTTP server in a separate goroutine
	go func() {
		log.Printf("Server started listening on %s", server.Addr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	// Wait for SIGINT or SIGTERM
	<-ctx.Done()
	log.Println("Shutdown signal received, initiating graceful shutdown...")

	// Deadline context for draining active connections (10 seconds)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Drain in-flight HTTP requests
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	} else {
		log.Println("HTTP server stopped cleanly")
	}

	// 2. Flush and close Kafka reader and writer
	if err := kafka.Close(); err != nil {
		log.Printf("Kafka close error: %v", err)
	} else {
		log.Println("Kafka connections closed cleanly")
	}

	log.Println("Graceful shutdown completed successfully")
}
