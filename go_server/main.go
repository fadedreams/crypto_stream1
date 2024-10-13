package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var (
	wsURL  = "wss://ws.coinapi.io/v1/"
	apiKey = "C75C9189-93B0-4130-A19F-30857A08DDD5"
)

type server struct {
	pb.UnimplementedCryptoStreamServer
	js nats.JetStreamContext
	mu sync.Mutex
}

func (s *server) StreamQuotes(empty *pb.Empty, stream pb.CryptoStream_StreamQuotesServer) error {
	// Create subscription without the Durable option
	sub, err := s.js.PullSubscribe("QUOTES", "crypto-stream-consumer")
	if err != nil {
		return fmt.Errorf("error subscribing to QUOTES: %v", err)
	}

	for {
		msgs, err := sub.Fetch(10, nats.MaxWait(time.Second))
		if err != nil && err != nats.ErrTimeout {
			log.Printf("Error fetching messages: %v", err)
			continue
		}

		for _, msg := range msgs {
			var quote pb.Quote
			if err := json.Unmarshal(msg.Data, &quote); err != nil {
				log.Printf("Error unmarshaling quote: %v", err)
				msg.Nak()
				continue
			}

			if err := stream.Send(&quote); err != nil {
				log.Printf("Error sending quote: %v", err)
				msg.Nak()
				continue
			}

			msg.Ack()
			printQuoteStatus("Sent", &quote)
		}

		if stream.Context().Err() != nil {
			return nil
		}
	}
}

func (s *server) AcknowledgeQuote(ctx context.Context, ack *pb.Ack) (*pb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	printAckReceived(ack)
	return &pb.Empty{}, nil
}

func main() {
	// Connect to NATS
	natsURLs := []string{
		"nats://localhost:4222",
		"nats://nats:4222",
	}

	var nc *nats.Conn
	var err error

	for _, url := range natsURLs {
		nc, err = nats.Connect(url)
		if err == nil {
			log.Printf("Connected to NATS at %s", url)
			break
		}
		log.Printf("Failed to connect to NATS at %s: %v", url, err)
	}

	if nc == nil {
		log.Fatalf("Failed to connect to any NATS server")
	}
	defer nc.Close()

	// Create JetStream context
	js, err := nc.JetStream()
	if err != nil {
		log.Fatalf("Error creating JetStream context: %v", err)
	}

	// Create or get the stream
	_, err = js.AddStream(&nats.StreamConfig{
		Name:     "CRYPTO_QUOTES",
		Subjects: []string{"QUOTES"},
		Storage:  nats.MemoryStorage,
	})
	if err != nil {
		log.Fatalf("Error creating stream: %v", err)
	}

	// Create or get the consumer with a single durable configuration
	_, err = js.AddConsumer("CRYPTO_QUOTES", &nats.ConsumerConfig{
		Durable:       "crypto-stream-durable",
		AckPolicy:     nats.AckExplicitPolicy,
		DeliverPolicy: nats.DeliverAllPolicy,
	})
	if err != nil {
		log.Fatalf("Error creating consumer: %v", err)
	}

	s := &server{js: js}

	// Start WebSocket connection in a separate goroutine
	go func() {
		if err := reconnectWebSocket(js); err != nil {
			log.Fatalf("Error in WebSocket: %v", err)
		}
	}()

	// Create gRPC server
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}
	srv := grpc.NewServer()
	pb.RegisterCryptoStreamServer(srv, s)
	reflection.Register(srv)

	// Initialize grpc-web wrapper
	wrapped := grpcweb.WrapServer(srv)

	// Start HTTP server for grpc-web
	go func() {
		httpServer := &http.Server{
			Addr: ":8085",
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
		log.Println("gRPC-Web server is running on port :8085")
		if err := httpServer.ListenAndServe(); err != nil {
			log.Fatalf("Failed to serve gRPC-Web: %v", err)
		}
	}()

	// Graceful shutdown handling
	go func() {
		log.Println("gRPC server is running on port :50051")
		if err := srv.Serve(lis); err != nil {
			log.Fatalf("Failed to serve: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	<-quit
	log.Println("Shutting down gRPC server...")
	srv.GracefulStop()
	log.Println("gRPC server has stopped")
}

func reconnectWebSocket(js nats.JetStreamContext) error {
	const (
		maxRetries     = 5
		baseRetryDelay = 2 * time.Second
	)

	var retryCount int
	for {
		ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			log.Printf("Failed to connect to WebSocket: %v", err)
			if retryCount >= maxRetries {
				return fmt.Errorf("max retries reached, unable to connect to WebSocket")
			}
			time.Sleep(baseRetryDelay * (1 << retryCount))
			retryCount++
			continue
		}
		defer ws.Close()
		retryCount = 0

		log.Println("Connected to WebSocket")

		helloMessage := map[string]interface{}{
			"type":                      "hello",
			"apikey":                    apiKey,
			"heartbeat":                 true,
			"subscribe_data_type":       []string{"quote"},
			"subscribe_filter_asset_id": []string{"BTC/USD"},
		}

		if err := ws.WriteJSON(helloMessage); err != nil {
			log.Printf("Failed to send hello message: %v", err)
			continue
		}

		for {
			_, message, err := ws.ReadMessage()
			if err != nil {
				log.Printf("WebSocket read error: %v", err)
				break
			}

			var data map[string]interface{}
			if err := json.Unmarshal(message, &data); err != nil {
				log.Printf("Failed to unmarshal message: %v", err)
				continue
			}

			if err := validateQuoteData(data); err != nil {
				log.Printf("Invalid quote data: %v", err)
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
					log.Printf("Error marshaling quote: %v", err)
					continue
				}

				_, err = js.Publish("QUOTES", quoteJSON)
				if err != nil {
					log.Printf("Error publishing quote to NATS: %v", err)
				}
			}
		}

		log.Println("WebSocket connection lost, attempting to reconnect...")
		retryCount++
		if retryCount >= maxRetries {
			log.Printf("Reached max retry attempts (%d), aborting reconnection", maxRetries)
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

func printQuoteStatus(status string, quote *pb.Quote) {
	log.Printf("%s quote: %+v", status, quote)
}

func printAckReceived(ack *pb.Ack) {
	log.Printf("Received acknowledgment for quote: %+v", ack)
}
