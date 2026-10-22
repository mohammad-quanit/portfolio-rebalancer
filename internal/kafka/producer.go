package kafka

import (
	"context"
	"fmt"
	"log"
	"time"

	"portfolio-rebalancer/internal/config"

	"github.com/segmentio/kafka-go"
)

var (
	writer   *kafka.Writer
	reader   *kafka.Reader
	kafkaCfg config.Kafka
)

// InitKafka initializes kafka connection and verifies broker connectivity
func InitKafka(cfg config.Kafka) error {
	kafkaCfg = cfg

	writer = &kafka.Writer{
		Addr:                   kafka.TCP(cfg.Broker),
		Topic:                  cfg.Topic,
		Balancer:               &kafka.Hash{}, // Guarantees messages with same key (UserID) go to same partition
		AllowAutoTopicCreation: true,
		WriteTimeout:           10 * time.Second,
		ReadTimeout:            10 * time.Second,
		MaxAttempts:            3,
	}

	dialer := &kafka.Dialer{
		Timeout:   5 * time.Second,
		DualStack: true,
	}

	maxRetries := 10
	retryInterval := 3 * time.Second
	var lastErr error

	for i := 1; i <= maxRetries; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		conn, err := dialer.DialContext(ctx, "tcp", cfg.Broker)
		if err == nil {
			// Verify cluster metadata/controller is responsive
			_, err = conn.Brokers()
			conn.Close()
			cancel()

			if err == nil {
				log.Println("Kafka is ready")
				return nil
			}
		} else {
			cancel()
		}

		lastErr = err
		log.Printf("Waiting for Kafka to be ready (attempt %d/%d): %v", i, maxRetries, lastErr)
		time.Sleep(retryInterval)
	}

	return fmt.Errorf("failed to connect to Kafka at %s after %d retries: %w", cfg.Broker, maxRetries, lastErr)
}

// PublishMessage sends a message with an optional key for partition routing
func PublishMessage(ctx context.Context, key string, payload []byte) error {
	if writer == nil {
		log.Println("Kafka writer is nil; skipping message publish")
		return fmt.Errorf("kafka writer not initialized")
	}

	msg := kafka.Message{
		Key:   []byte(key),
		Value: payload,
	}

	return writer.WriteMessages(ctx, msg)
}

// ConsumeMessage starts a background consumer worker
func ConsumeMessage(ctx context.Context, handler func(key string, payload []byte) error) error {
	if kafkaCfg.Broker == "" || kafkaCfg.Topic == "" {
		log.Println("Kafka consumer config not set; skipping consumer start.")
		return nil
	}

	reader = kafka.NewReader(kafka.ReaderConfig{
		Brokers:   []string{kafkaCfg.Broker},
		Topic:     kafkaCfg.Topic,
		Partition: 0,
		MinBytes:  10e3, // 10KB
		MaxBytes:  10e6, // 10MB
	})

	reader.SetOffset(kafka.FirstOffset)

	go func() {
		defer reader.Close()
		log.Printf("Kafka consumer started listening on topic %q (partition: 0)\n", kafkaCfg.Topic)

		for {
			select {
			case <-ctx.Done():
				log.Println("Kafka consumer context canceled, shutting down...")
				return
			default:
			}

			msg, err := reader.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("Kafka read error: %v\n", err)
				time.Sleep(1 * time.Second)
				continue
			}

			// Process the message via handler
			if err := handler(string(msg.Key), msg.Value); err != nil {
				log.Printf("Error processing Kafka message (key=%s): %v\n", string(msg.Key), err)
			}
		}
	}()

	return nil
}

// Close gracefully flushes and terminates Kafka writer and reader connections.
func Close() error {
	var errs []error

	if writer != nil {
		if err := writer.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing writer: %w", err))
		}
	}

	if reader != nil {
		if err := reader.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing reader: %w", err))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("kafka close errors: %v", errs)
	}
	return nil
}
