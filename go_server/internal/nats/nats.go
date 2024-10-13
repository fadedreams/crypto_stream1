package nats

import (
	"fmt"

	"appwg1/internal/config"

	"github.com/nats-io/nats.go"
	"go.uber.org/zap"
)

func ConnectToNATS(urls []string, logger *zap.SugaredLogger) (*nats.Conn, error) {
	var nc *nats.Conn
	var err error

	for _, url := range urls {
		nc, err = nats.Connect(url)
		if err == nil {
			logger.Infow("connected to NATS", "url", url)
			return nc, nil
		}
		logger.Errorw("failed to connect to NATS", "url", url, "error", err)
	}

	return nil, fmt.Errorf("failed to connect to any NATS server")
}

func SetupJetStream(nc *nats.Conn, config *config.Config, logger *zap.SugaredLogger) (nats.JetStreamContext, error) {
	js, err := nc.JetStream()
	if err != nil {
		return nil, fmt.Errorf("error creating JetStream context: %v", err)
	}

	// Create or get the stream
	_, err = js.AddStream(&nats.StreamConfig{
		Name:     "CRYPTO_QUOTES",
		Subjects: []string{config.StreamName},
		Storage:  nats.MemoryStorage,
	})
	if err != nil {
		return nil, fmt.Errorf("error creating stream: %v", err)
	}

	// Create or get the consumer with a single durable configuration
	_, err = js.AddConsumer("CRYPTO_QUOTES", &nats.ConsumerConfig{
		Durable:       config.ConsumerDurable,
		AckPolicy:     nats.AckExplicitPolicy,
		DeliverPolicy: nats.DeliverAllPolicy,
	})
	if err != nil {
		return nil, fmt.Errorf("error creating consumer: %v", err)
	}

	logger.Info("JetStream setup completed successfully")
	return js, nil
}
