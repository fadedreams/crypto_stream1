package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"

	pb "appwg1/grpcgen"
	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
	"google.golang.org/grpc"
)

var (
	wsURL  string
	apiKey string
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
		printQuoteStatus("Sent", quote)
		ack := <-s.ackChan
		printAckReceived(ack)
	}
	return nil
}

func (s *server) AcknowledgeQuote(ctx context.Context, ack *pb.Ack) (*pb.Empty, error) {
	s.ackChan <- ack
	return &pb.Empty{}, nil
}

func main() {
	// Load environment variables from the .env file
	err := godotenv.Load()
	if err != nil {
		log.Fatalf("Error loading .env file")
	}

	// Get the WebSocket URL and API key from environment variables
	wsURL = os.Getenv("WS_URL")
	apiKey = os.Getenv("API_KEY")

	if wsURL == "" || apiKey == "" {
		log.Fatalf("WS_URL and API_KEY environment variables must be set")
	}

	quoteChan := make(chan *pb.Quote, 10)
	ackChan := make(chan *pb.Ack)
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
