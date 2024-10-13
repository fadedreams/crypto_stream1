package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	pb "appwg1/grpcgen"
	"github.com/gorilla/websocket"
	"github.com/improbable-eng/grpc-web/go/grpcweb"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sony/gobreaker"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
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

// RateLimiter wraps the rate limiting functionality
type RateLimiter struct {
	limiter *rate.Limiter
	logger  *zap.SugaredLogger
}

// NewRateLimiter creates a new rate limiter with specified requests per second
func NewRateLimiter(rps float64, burst int, logger *zap.SugaredLogger) *RateLimiter {
	return &RateLimiter{
		limiter: rate.NewLimiter(rate.Limit(rps), burst),
		logger:  logger,
	}
}

type Metrics struct {
	QuotesReceived      prometheus.Counter
	QuotesSent          prometheus.Counter
	WebSocketReconnects prometheus.Counter
	RateLimitExceeded   prometheus.Counter
}

func NewMetrics() *Metrics {
	return &Metrics{
		QuotesReceived: promauto.NewCounter(prometheus.CounterOpts{
			Name: "quotes_received_total",
			Help: "The total number of quotes received from WebSocket",
		}),
		QuotesSent: promauto.NewCounter(prometheus.CounterOpts{
			Name: "quotes_sent_total",
			Help: "The total number of quotes sent to gRPC clients",
		}),
		WebSocketReconnects: promauto.NewCounter(prometheus.CounterOpts{
			Name: "websocket_reconnects_total",
			Help: "The total number of WebSocket reconnection attempts",
		}),
		RateLimitExceeded: promauto.NewCounter(prometheus.CounterOpts{
			Name: "rate_limit_exceeded_total",
			Help: "The total number of times the rate limit was exceeded",
		}),
	}
}

type Server struct {
	pb.UnimplementedCryptoStreamServer
	js              nats.JetStreamContext
	mu              sync.Mutex
	config          *Config
	websocketDialer *websocket.Dialer
	logger          *zap.SugaredLogger
	metrics         *Metrics
	circuitBreaker  *gobreaker.CircuitBreaker
}

func NewServer(js nats.JetStreamContext, config *Config, logger *zap.SugaredLogger) *Server {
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
		metrics:         NewMetrics(),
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
			// If we've successfully completed streamQuotesInternal, we can exit
			return nil
		}

		// Check if the context is done before attempting to reconnect
		// If stream.Context().Err() returns an error, it means that the context is done, either because the client has disconnected, canceled the request, or the server has shut down. There's no point in attempting to reconnect to the WebSocket or continue streaming in such cases.
		if stream.Context().Err() != nil {
			return stream.Context().Err()
		}

		s.logger.Info("Attempting to reconnect to main service...")
		time.Sleep(5 * time.Second) // Wait before retrying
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

			// Check if the circuit is closed and we can return to normal operation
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

func (s *Server) reconnectWebSocket() error {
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

func main() {
	config := &Config{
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

	logger, _ := zap.NewProduction()
	defer logger.Sync()
	sugar := logger.Sugar()

	nc, err := connectToNATS(config.NatsUrls, sugar)
	if err != nil {
		sugar.Fatalw("failed to connect to NATS", "error", err)
	}
	defer nc.Close()

	js, err := setupJetStream(nc, config, sugar)
	if err != nil {
		sugar.Fatalw("failed to setup JetStream", "error", err)
	}

	server := NewServer(js, config, sugar)

	// Start WebSocket connection in a separate goroutine
	go func() {
		if err := server.reconnectWebSocket(); err != nil {
			sugar.Fatalw("error in WebSocket", "error", err)
		}
	}()

	// Create gRPC server
	grpcServer := setupGRPCServer(server)

	// Start HTTP server for grpc-web
	go startGRPCWebServer(grpcServer, config.GrpcWebPort, sugar)

	// Start Prometheus metrics server
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		sugar.Infof("Prometheus metrics server is running on port %s", config.PrometheusPort)
		if err := http.ListenAndServe(config.PrometheusPort, nil); err != nil {
			sugar.Fatalw("failed to start Prometheus metrics server", "error", err)
		}
	}()

	// Start gRPC server
	lis, err := net.Listen("tcp", config.GrpcPort)
	if err != nil {
		sugar.Fatalw("failed to listen", "error", err)
	}

	go func() {
		sugar.Infof("gRPC server is running on port %s", config.GrpcPort)
		if err := grpcServer.Serve(lis); err != nil {
			sugar.Fatalw("failed to serve", "error", err)
		}
	}()

	// Graceful shutdown handling
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	<-quit
	sugar.Info("shutting down gRPC server...")
	grpcServer.GracefulStop()
	sugar.Info("gRPC server has stopped")
}

func connectToNATS(urls []string, logger *zap.SugaredLogger) (*nats.Conn, error) {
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

func setupJetStream(nc *nats.Conn, config *Config, logger *zap.SugaredLogger) (nats.JetStreamContext, error) {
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

// StreamServerInterceptor returns a new stream server interceptor for rate limiting
func (rl *RateLimiter) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !rl.limiter.Allow() {
			rl.logger.Warnw("rate limit exceeded",
				"method", info.FullMethod,
				"limit", rl.limiter.Limit(),
				"burst", rl.limiter.Burst())
			return status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		return handler(srv, ss)
	}
}

func setupGRPCServer(server *Server) *grpc.Server {
	// Create a rate limiter with 10 requests per second and burst of 20
	rateLimiter := NewRateLimiter(10, 20, server.logger)

	// Create server with the stream interceptor
	srv := grpc.NewServer(
		grpc.StreamInterceptor(rateLimiter.StreamServerInterceptor()),
	)

	pb.RegisterCryptoStreamServer(srv, server)
	reflection.Register(srv)
	return srv
}

func startGRPCWebServer(grpcServer *grpc.Server, port string, logger *zap.SugaredLogger) {
	wrapped := grpcweb.WrapServer(grpcServer)

	httpServer := &http.Server{
		Addr: port,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Grpc-Web, X-User-Agent")

			if r.Method == http.MethodOptions {
				return
			}

			if wrapped.IsGrpcWebRequest(r) {
				wrapped.ServeHTTP(w, r)
			} else {
				http.NotFound(w, r)
			}
		}),
	}
	logger.Infof("gRPC-Web server is running on port %s", port)
	if err := httpServer.ListenAndServe(); err != nil {
		logger.Fatalw("failed to serve gRPC-Web", "error", err)
	}
}

