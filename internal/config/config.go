package config

import "os"

const (
	defaultDatabaseURL = "postgres://pipeline:pipeline@localhost:5432/pipeline"
	defaultRabbitMQURL = "amqp://guest:guest@localhost:5672/"
)

func DatabaseURL() string {
	return EnvOrDefault("DATABASE_URL", defaultDatabaseURL)
}

func RabbitMQURL() string {
	return EnvOrDefault("RABBITMQ_URL", defaultRabbitMQURL)
}

func EnvOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
