package server

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	pb "appwg1/grpcgen"
	"appwg1/internal/config"
	"appwg1/internal/metrics"
	// "appwg1/internal/websocket"
	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
	"github.com/sony/gobreaker"
	"go.uber.org/zap"
	// "google.golang.org/grpc/codes"
	// "google.golang.org/grpc/status"
)

type Server struct {
	pb.UnimplementedCryptoStreamServer
	js              nats.JetStreamContext
	mu              sync.Mutex
	config          *config.Config
	websocketDialer *websocket.Dialer
	logger          *zap.SugaredLogger
	metrics         *metrics.Metrics
	circuitBreaker  *gobreaker.CircuitBreaker
}

func NewServer(js nats.JetStreamContext, config *config.Config, logger *zap.SugaredLogger) *Server {
	cb := gobreaker.NewCircuitBreaker(gobreaker.Settings{
		Name:        "StreamQuotes",
		MaxRequests: 5,
		Interval:    10 * time.Second,
		Timeout:     30 * time.Second,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			failureRatio := float64(counts.TotalFailures) / float64(counts.Requests)
			return counts.Requests >= 3 && failureRatio >= 0.6
		},
		OnStateChange: func(name string, from gobreaker.State, to gobreaker.State) {
			logger.Infow("Circuit breaker state changed", "name", name, "from", from, "to", to)
		},
	})

	return &Server{
		js:              js,
		config:          config,
		websocketDialer: websocket.DefaultDialer,
		logger:          logger,
		metrics:         metrics.NewMetrics(),
		circuitBreaker:  cb,
	}
}

func (s *Server) StreamQuotes(empty *pb.Empty, stream pb.CryptoStream_StreamQuotesServer) error {
	for {
		_, err := s.circuitBreaker.Execute(func() (interface{}, error) {
			return nil, s.streamQuotesInternal(stream)
		})

		if err != nil {
			s.logger.Warnw("Circuit breaker tripped, using fallback", "error", err)
			if fallbackErr := s.fallbackStreamQuotes(stream); fallbackErr != nil {
				s.logger.Errorw("Fallback mechanism failed", "error", fallbackErr)
				return fallbackErr
			}
		} else {
			return nil
		}

		if stream.Context().Err() != nil {
			return stream.Context().Err()
		}

		s.logger.Info("Attempting to reconnect to main service...")
		time.Sleep(5 * time.Second)
	}
}

func (s *Server) streamQuotesInternal(stream pb.CryptoStream_StreamQuotesServer) error {
	sub, err := s.js.PullSubscribe(s.config.StreamName, s.config.ConsumerName)
	if err != nil {
		s.logger.Errorw("error subscribing to stream", "stream", s.config.StreamName, "error", err)
		return fmt.Errorf("error subscribing to %s: %v", s.config.StreamName, err)
	}

	for {
		msgs, err := sub.Fetch(10, nats.MaxWait(time.Second))
		if err != nil && err != nats.ErrTimeout {
			s.logger.Errorw("error fetching messages", "error", err)
			return err
		}

		for _, msg := range msgs {
			var quote pb.Quote
			if err := json.Unmarshal(msg.Data, &quote); err != nil {
				s.logger.Errorw("error unmarshaling quote", "error", err)
				msg.Nak()
				continue
			}

			if err := stream.Send(&quote); err != nil {
				s.logger.Errorw("error sending quote", "error", err)
				msg.Nak()
				return err
			}

			msg.Ack()
			s.metrics.QuotesSent.Inc()
			s.logger.Infow("quote sent", "quote", quote)
		}

		if stream.Context().Err() != nil {
			return stream.Context().Err()
		}
	}
}

func (s *Server) fallbackStreamQuotes(stream pb.CryptoStream_StreamQuotesServer) error {
	s.logger.Warn("Using fallback mechanism for StreamQuotes")
	fallbackQuote := &pb.Quote{
		Type:         "quote",
		SymbolId:     "FALLBACK_BTC/USD",
		AskPrice:     50000.0,
		AskSize:      1.0,
		BidPrice:     49900.0,
		BidSize:      1.0,
		TimeCoinapi:  time.Now().UTC().Format(time.RFC3339),
		TimeExchange: time.Now().UTC().Format(time.RFC3339),
	}

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := stream.Send(fallbackQuote); err != nil {
				s.logger.Errorw("error sending fallback quote", "error", err)
				return err
			}
			s.metrics.QuotesSent.Inc()
			s.logger.Infow("fallback quote sent", "quote", fallbackQuote)

			if s.circuitBreaker.State() == gobreaker.StateClosed {
				s.logger.Info("Circuit closed, returning to normal operation")
				return nil
			}

		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func (s *Server) AcknowledgeQuote(ctx context.Context, ack *pb.Ack) (*pb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logger.Infow("quote acknowledged", "ack", ack)
	return &pb.Empty{}, nil
}

func (s *Server) ReconnectWebSocket() error {
	const (
		maxRetries     = 5
		baseRetryDelay = 2 * time.Second
	)

	var retryCount int
	for {
		ws, _, err := s.websocketDialer.Dial(s.config.WSUrl, nil)
		if err != nil {
			s.logger.Errorw("failed to connect to WebSocket", "error", err)
			if retryCount >= maxRetries {
				return fmt.Errorf("max retries reached, unable to connect to WebSocket")
			}
			time.Sleep(baseRetryDelay * (1 << retryCount))
			retryCount++
			s.metrics.WebSocketReconnects.Inc()
			continue
		}
		defer ws.Close()
		retryCount = 0

		s.logger.Info("connected to WebSocket")

		helloMessage := map[string]interface{}{
			"type":                      "hello",
			"apikey":                    s.config.ApiKey,
			"heartbeat":                 true,
			"subscribe_data_type":       []string{"quote"},
			"subscribe_filter_asset_id": []string{"BTC/USD"},
		}

		if err := ws.WriteJSON(helloMessage); err != nil {
			s.logger.Errorw("failed to send hello message", "error", err)
			continue
		}

		for {
			_, message, err := ws.ReadMessage()
			if err != nil {
				s.logger.Errorw("WebSocket read error", "error", err)
				break
			}

			var data map[string]interface{}
			if err := json.Unmarshal(message, &data); err != nil {
				s.logger.Errorw("failed to unmarshal message", "error", err)
				continue
			}

			if err := validateQuoteData(data); err != nil {
				s.logger.Errorw("invalid quote data", "error", err)
				continue
			}

			if data["type"] == "quote" {
				quote := &pb.Quote{
					Type:         data["type"].(string),
					SymbolId:     data["symbol_id"].(string),
					AskPrice:     data["ask_price"].(float64),
					AskSize:      data["ask_size"].(float64),
					BidPrice:     data["bid_price"].(float64),
					BidSize:      data["bid_size"].(float64),
					TimeCoinapi:  data["time_coinapi"].(string),
					TimeExchange: data["time_exchange"].(string),
				}

				quoteJSON, err := json.Marshal(quote)
				if err != nil {
					s.logger.Errorw("error marshaling quote", "error", err)
					continue
				}

				_, err = s.js.Publish(s.config.StreamName, quoteJSON)
				if err != nil {
					s.logger.Errorw("error publishing quote to NATS", "error", err)
				} else {
					s.metrics.QuotesReceived.Inc()
					s.logger.Infow("quote received and published", "quote", quote)
				}
			}
		}

		s.logger.Warn("WebSocket connection lost, attempting to reconnect...")
		retryCount++
		if retryCount >= maxRetries {
			s.logger.Error("reached max retry attempts, aborting reconnection")
			return fmt.Errorf("max retries reached, unable to reconnect to WebSocket")
		}

		time.Sleep(baseRetryDelay * (1 << (retryCount - 1)))
	}
}

func validateQuoteData(data map[string]interface{}) error {
	if _, ok := data["symbol_id"]; !ok {
		return fmt.Errorf("missing symbol_id")
	}
	if _, ok := data["bid_price"]; !ok {
		return fmt.Errorf("missing bid_price")
	}
	return nil
}
