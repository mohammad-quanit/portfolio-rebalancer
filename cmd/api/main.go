package main

import (
	"context"
	"log"
	"net/http"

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

	// Start background Kafka consumer to process rebalances asynchronously
	ctx := context.Background()
	if err := kafka.ConsumeMessage(ctx, func(key string, payload []byte) error {
		return services.ProcessRebalanceEvent(ctx, payload)
	}); err != nil {
		log.Fatalf("Failed to start Kafka consumer: %v", err)
	}

	http.HandleFunc("/portfolio", handlers.HandlePortfolio)
	http.HandleFunc("/rebalance", handlers.HandleRebalance)

	log.Println("Server started at :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
