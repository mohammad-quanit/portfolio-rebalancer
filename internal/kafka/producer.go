package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"portfolio-rebalancer/internal/config"
	"portfolio-rebalancer/internal/models"

	"github.com/segmentio/kafka-go"
)

var (
	writer    *kafka.Writer
	reader    *kafka.Reader
	kafkaCfg  config.Kafka
	dlqWriter *kafka.Writer
)

// InitDLQWriter initializes DLQ writer using kafka
func InitDLQWriter(cfg config.Kafka) error {
	dlqTopic := cfg.DLQTopic
	if dlqTopic == "" {
		dlqTopic = cfg.Topic + "-dlq"
	}

	dlqWriter = &kafka.Writer{
		Addr:                   kafka.TCP(cfg.Broker),
		Topic:                  dlqTopic,
		Balancer:               &kafka.Hash{},
		AllowAutoTopicCreation: true,
		WriteTimeout:           10 * time.Second,
		ReadTimeout:            10 * time.Second,
		MaxAttempts:            3,
	}

	return nil
}

// InitKafka initializes kafka connection and verifies broker connectivity
func InitKafka(cfg config.Kafka) error {
	kafkaCfg = cfg

	if err := InitDLQWriter(kafkaCfg); err != nil {
		return err
	}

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

	if dlqWriter != nil {
		if err := dlqWriter.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing dlq writer: %w", err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("kafka close errors: %v", errs)
	}
	return nil
}

// PublishDLQ sends failed messages to the DLQ topic.
func PublishDLQ(ctx context.Context, key string, rawPayload []byte, reason error, attempts int) error {
	if dlqWriter == nil {
		return fmt.Errorf("dlq writer not initialized")
	}

	dlqMsg := models.DLQMessage{
		OriginalKey:   key,
		Payload:       string(rawPayload),
		ErrorReason:   reason.Error(),
		RetryAttempts: attempts,
		FailedAt:      time.Now(),
	}

	bytes, err := json.Marshal(dlqMsg)
	if err != nil {
		return err
	}

	return dlqWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: bytes,
	})
}
