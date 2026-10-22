package config

import (
	"encoding/json"
	"fmt"
	"os"
)

const DefaultPath = "config.json"

type Config struct {
	Local         bool          `json:"local"`
	Elasticsearch Elasticsearch `json:"elasticsearch"`
	Kafka         Kafka         `json:"kafka"`
}

type Elasticsearch struct {
	URL string `json:"url"`
}

type Kafka struct {
	Broker string `json:"broker"`
	Topic  string `json:"topic"`
}

func Load(path string) (Config, error) {
	if path == "" {
		path = DefaultPath
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %s: %w", path, err)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config %s: %w", path, err)
	}
	// TODO: remove this temp code
	if cfg.Local {
		cfg.Elasticsearch.URL = "http://localhost:9200"
		cfg.Kafka.Broker = "localhost:9092"
	}
	if cfg.Elasticsearch.URL == "" {
		return Config{}, fmt.Errorf("elasticsearch.url is required")
	}
	if cfg.Kafka.Broker == "" {
		return Config{}, fmt.Errorf("kafka.broker is required")
	}
	if cfg.Kafka.Topic == "" {
		return Config{}, fmt.Errorf("kafka.topic is required")
	}

	return cfg, nil
}
