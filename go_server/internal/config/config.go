package config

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
	return &Config{
		WSUrl:           "wss://ws.coinapi.io/v1/",
		ApiKey:          "C75C9189-93B0-4130-A19F-30857A08DDD5",
		NatsUrls:        []string{"nats://localhost:4222", "nats://nats:4222"},
		GrpcPort:        ":50051",
		GrpcWebPort:     ":8085",
		PrometheusPort:  ":9091",
		StreamName:      "QUOTES",
		ConsumerName:    "crypto-stream-consumer",
		ConsumerDurable: "crypto-stream-durable",
	}
}
