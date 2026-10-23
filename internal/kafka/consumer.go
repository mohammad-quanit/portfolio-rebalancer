package kafka

import (
	"context"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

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

			// Process the message via retries and DLQ routing
			maxRetries := 3
			var lastErr error

			for attempt := 1; attempt <= maxRetries; attempt++ {
				lastErr = handler(string(msg.Key), msg.Value)
				if lastErr == nil {
					break
				}
				log.Printf("Error processing Kafka message (key=%s, attempt=%d): %v\n", string(msg.Key), attempt, lastErr)
				if attempt < maxRetries {
					// exponential backoff
					time.Sleep(time.Duration(attempt*200) * time.Millisecond)
				}
			}

			// If all retries exhausted, send to Dead Letter Queue
			if lastErr != nil {
				if err := PublishDLQ(context.Background(), string(msg.Key), msg.Value, lastErr, maxRetries); err != nil {
					log.Printf("Failed to publish message to DLQ (key=%s): %v\n", string(msg.Key), err)
				}
			}
		}
	}()

	return nil
}
