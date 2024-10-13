package main

import (
	"context"
	"fmt"
	"log"
	"time"

	pb "appwg1/grpcgen" // Adjust this import path to match your generated proto path
	"google.golang.org/grpc"
)

func main() {
	// Create the connection once outside the loop
	conn, err := grpc.Dial("localhost:50051", grpc.WithInsecure())
	if err != nil {
		log.Fatalf("did not connect: %v", err)
	}
	defer conn.Close() // Ensure connection is closed when main exits

	client := pb.NewCryptoStreamClient(conn)

	for {
		// Create a context for the streaming with an appropriate timeout
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second) // Increased timeout to 5 seconds
		defer cancel()

		stream, err := client.StreamQuotes(ctx, &pb.Empty{})
		if err != nil {
			log.Printf("Error while calling StreamQuotes: %v", err)
			time.Sleep(2 * time.Second) // Wait before retrying
			continue
		}

		for {
			quote, err := stream.Recv()
			if err != nil {
				if err.Error() == "rpc error: code = DeadlineExceeded desc = context deadline exceeded" {
					log.Printf("Timeout while receiving quote, retrying...")
					break // Exit the loop to reconnect
				}
				log.Printf("Error while receiving quote: %v", err)
				break // Exit the loop to reconnect on other errors
			}
			printQuoteReceived(quote)

			// Acknowledge the received quote
			_, err = client.AcknowledgeQuote(context.Background(), &pb.Ack{SymbolId: quote.SymbolId})
			if err != nil {
				log.Printf("Error while acknowledging quote: %v", err)
			}
		}
		log.Println("Stream closed, reconnecting...")
		time.Sleep(2 * time.Second) // Wait before reconnecting
	}
}

func printQuoteReceived(quote *pb.Quote) {
	fmt.Printf("Received Quote: %+v\n", quote)
}
