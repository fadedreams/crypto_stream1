package config

import (
	"log"
	"os"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	WSUrl           string
	ApiKey          string
	NatsUrls        []string
	GrpcPort        string
	GrpcWebPort     string
	PrometheusPort  string
	StreamName      string
	ConsumerName    string
	ConsumerDurable string
}

func NewConfig() *Config {
	// Load .env file
	err := godotenv.Load()
	if err != nil {
		log.Fatalf("Error loading .env file: %v", err)
	}

	return &Config{
		WSUrl:           getEnv("WSUrl", "wss://ws.coinapi.io/v1/"),
		ApiKey:          getEnv("ApiKey", "C75C9189-93B0-4130-A19F-30857A08DDD5"),
		NatsUrls:        getEnvSlice("NatsUrls", []string{"nats://localhost:4222", "nats://nats:4222"}),
		GrpcPort:        getEnv("GrpcPort", ":50051"),
		GrpcWebPort:     getEnv("GrpcWebPort", ":8085"),
		PrometheusPort:  getEnv("PrometheusPort", ":9091"),
		StreamName:      getEnv("StreamName", "QUOTES"),
		ConsumerName:    getEnv("ConsumerName", "crypto-stream-consumer"),
		ConsumerDurable: getEnv("ConsumerDurable", "crypto-stream-durable"),
	}
}

func getEnv(key string, defaultValue string) string {
	value, exists := os.LookupEnv(key)
	if !exists {
		return defaultValue
	}
	return value
}

func getEnvSlice(key string, defaultValue []string) []string {
	value, exists := os.LookupEnv(key)
	if !exists {
		return defaultValue
	}
	return strings.Split(value, ",")
}
