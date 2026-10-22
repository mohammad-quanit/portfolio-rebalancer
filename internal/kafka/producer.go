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
	kafkaCfg config.Kafka
)

// InitKafka initializes kafka connection
func InitKafka(cfg config.Kafka) error {
	kafkaCfg = cfg

	writer = &kafka.Writer{
		Addr:     kafka.TCP(cfg.Broker),
		Topic:    cfg.Topic,
		Balancer: &kafka.LeastBytes{},
	}

	// Retry logic to check Kafka availability
	for i := 0; i < 10; i++ {
		err := writer.WriteMessages(context.Background(), kafka.Message{
			Value: []byte("ping"),
		})
		if err == nil {
			log.Println("Kafka is ready")
			return nil
		}
		log.Println("Waiting for Kafka to be ready...")
		time.Sleep(2 * time.Second)
	}

	return nil
}

func PublishMessage(ctx context.Context, payload []byte) error {
	if writer == nil {
		log.Println("Kafka writer is nil; skipping message publish")
		return fmt.Errorf("kafka writer not initialized")
	}

	msg := kafka.Message{
		Value: payload,
	}

	return writer.WriteMessages(ctx, msg)
}

func ConsumeMessage(ctx context.Context, handler func(kafka.Message)) error {
	if kafkaCfg.Broker == "" || kafkaCfg.Topic == "" {
		log.Println("Kafka consumer config not set; skipping consumer start.")
		return nil
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   []string{kafkaCfg.Broker},
		Topic:     kafkaCfg.Topic,
		Partition: 0,
		MinBytes:  10e3, // 10KB
		MaxBytes:  10e6, // 10MB
	})

	reader.SetOffset(kafka.FirstOffset)

	go func() {
		defer reader.Close()
		for {
			msg, err := reader.ReadMessage(ctx)
			if err != nil {
				log.Printf("Kafka read error: %v\n", err)
				continue
			}

			handler(msg)
		}
	}()

	log.Println("Kafka consumer started")
	return nil
}
