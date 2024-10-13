package main

import (
	"context" // Import context package
	"encoding/json"
	"fmt"
	"log"
	"net"

	pb "appwg1/grpcgen" // Adjust this import path to match your generated proto path
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

var (
	wsURL  = "wss://ws.coinapi.io/v1/"
	apiKey = "C75C9189-93B0-4130-A19F-30857A08DDD5"
)

type server struct {
	pb.UnimplementedCryptoStreamServer
	quoteChan chan *pb.Quote
	ackChan   chan *pb.Ack
}

func (s *server) StreamQuotes(empty *pb.Empty, stream pb.CryptoStream_StreamQuotesServer) error {
	for quote := range s.quoteChan {
		if err := stream.Send(quote); err != nil {
			return err
		}
		printQuoteStatus("Sent", quote) // Print when quote is sent

		// Wait for acknowledgment from the client
		ack := <-s.ackChan
		printAckReceived(ack) // Print acknowledgment received
	}
	return nil
}

func (s *server) AcknowledgeQuote(ctx context.Context, ack *pb.Ack) (*pb.Empty, error) {
	// Forward the acknowledgment to the ackChan
	s.ackChan <- ack
	return &pb.Empty{}, nil // Return an Empty message and nil error
}

func main() {
	quoteChan := make(chan *pb.Quote, 10) // Buffered channel for backpressure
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

func reconnectWebSocket(quoteChan chan<- *pb.Quote) error {
	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("failed to connect to WebSocket: %w", err)
	}
	defer ws.Close()

	// Send the hello message to authenticate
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
			quoteChan <- quote
		}
	}
}

func printQuoteStatus(action string, quote *pb.Quote) {
	fmt.Printf("%s Quote: %+v\n", action, quote)
}

func printAckReceived(ack *pb.Ack) {
	fmt.Printf("Received Acknowledgment for Symbol ID: %s\n", ack.SymbolId)
}
