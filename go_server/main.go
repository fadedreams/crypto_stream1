package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	pb "appwg1/grpcgen"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

var (
	wsURL  = "wss://ws.coinapi.io/v1/"
	apiKey = "C75C9189-93B0-4130-A19F-30857A08DDD5"
)

// Server struct with channels and sync primitives
type server struct {
	pb.UnimplementedCryptoStreamServer
	quoteChan chan *pb.Quote
	ackChan   chan *pb.Ack
	mu        sync.Mutex // Mutex to protect shared resources
}

// StreamQuotes method with backpressure and synchronization
func (s *server) StreamQuotes(empty *pb.Empty, stream pb.CryptoStream_StreamQuotesServer) error {
	for {
		select {
		case quote := <-s.quoteChan:
			if err := stream.Send(quote); err != nil {
				return err
			}
			printQuoteStatus("Sent", quote)

			// Wait for acknowledgment from the client
			ack := <-s.ackChan
			printAckReceived(ack)
		default:
			// No quotes to send, you can implement some throttling or sleeping here
			time.Sleep(100 * time.Millisecond) // Adjust based on your use case
		}
	}
}

// AcknowledgeQuote method
func (s *server) AcknowledgeQuote(ctx context.Context, ack *pb.Ack) (*pb.Empty, error) {
	s.mu.Lock() // Lock before sending to avoid race conditions
	defer s.mu.Unlock()
	s.ackChan <- ack
	return &pb.Empty{}, nil
}

// Main function
func main() {
	quoteChan := make(chan *pb.Quote, 10) // Buffered channel for quotes
	ackChan := make(chan *pb.Ack)         // Channel for acknowledgments
	s := &server{quoteChan: quoteChan, ackChan: ackChan}

	go func() {
		if err := reconnectWebSocket(quoteChan); err != nil {
			log.Fatalf("Error in WebSocket: %v", err)
		}
	}()

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}
	srv := grpc.NewServer()
	pb.RegisterCryptoStreamServer(srv, s)

	log.Println("gRPC server is running on port :50051")
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}

// Reconnect to the WebSocket and read quotes
func reconnectWebSocket(quoteChan chan<- *pb.Quote) error {
	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("failed to connect to WebSocket: %w", err)
	}
	defer ws.Close()

	helloMessage := map[string]interface{}{
		"type":                      "hello",
		"apikey":                    apiKey,
		"heartbeat":                 true,
		"subscribe_data_type":       []string{"quote"},
		"subscribe_filter_asset_id": []string{"BTC/USD"},
	}

	if err := ws.WriteJSON(helloMessage); err != nil {
		return fmt.Errorf("failed to send hello message: %w", err)
	}

	for {
		_, message, err := ws.ReadMessage()
		if err != nil {
			return fmt.Errorf("failed to read message: %w", err)
		}

		var data map[string]interface{}
		if err := json.Unmarshal(message, &data); err != nil {
			log.Printf("Failed to unmarshal message: %s", err)
			continue // Skip invalid data
		}

		// Validate the data before sending
		if err := validateQuoteData(data); err != nil {
			log.Printf("Invalid quote data: %s", err)
			continue // Skip invalid data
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
			quoteChan <- quote
		}
	}
}

// Function to validate quote data
func validateQuoteData(data map[string]interface{}) error {
	if data["type"] != "quote" {
		return fmt.Errorf("invalid type: %v", data["type"])
	}
	// Add more validation as needed
	return nil
}

func printQuoteStatus(action string, quote *pb.Quote) {
	fmt.Printf("%s Quote: %+v\n", action, quote)
}

func printAckReceived(ack *pb.Ack) {
	fmt.Printf("Received Acknowledgment for Symbol ID: %s\n", ack.SymbolId)
}
