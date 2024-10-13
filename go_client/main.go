package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	pb "appwg1/grpcgen"                           // Adjust this import path to match your generated proto path
	"github.com/influxdata/influxdb-client-go/v2" // InfluxDB client
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

// Initialize InfluxDB client
func initInfluxDB() influxdb2.Client {
	return influxdb2.NewClient("http://localhost:8086", "esEMJBDi4oaUkBMFN0NIhUHAld0CJDLE93-S_mZRUa5oW_kJnqZZ65U-Vu3r75dB-XaiMWpbPNvtQtbMB0uQTg==") // Use your InfluxDB token
}

func writeToInfluxDB(client influxdb2.Client, quote *pb.Quote) {
	// Create a write API
	writeAPI := client.WriteAPI("org1", "bucket1")

	// Create a point
	p := influxdb2.NewPointWithMeasurement("quotes").
		AddTag("symbol", quote.SymbolId).
		AddField("ask_price", quote.AskPrice). // Updated field name
		AddField("ask_size", quote.AskSize).   // You can also save other fields if needed
		SetTime(time.Now())

	// Write point
	writeAPI.WritePoint(p)
	writeAPI.Flush() // Ensure the point is sent
}

// Define metrics
var (
	quoteReceivedCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "quotes_received_total",
			Help: "Total number of quotes received",
		},
		[]string{"symbol"},
	)

	acknowledgmentCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "acknowledgments_sent_total",
			Help: "Total number of acknowledgments sent",
		},
		[]string{"symbol"},
	)

	quoteProcessingDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "quote_processing_duration_seconds",
			Help:    "Duration of quote processing in seconds",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"symbol"},
	)
)

func init() {
	// Register metrics with Prometheus
	prometheus.MustRegister(quoteReceivedCounter)
	prometheus.MustRegister(acknowledgmentCounter)
	prometheus.MustRegister(quoteProcessingDuration)
}

func main() {
	// Start HTTP server to expose metrics
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		log.Println("Metrics server is running on :8080")
		log.Fatal(http.ListenAndServe(":8080", nil))
	}()

	// Initialize InfluxDB client
	influxDBClient := initInfluxDB()
	defer influxDBClient.Close() // Ensure the client is closed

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

			// Record metrics for received quote
			quoteReceivedCounter.WithLabelValues(quote.SymbolId).Inc()
			printQuoteReceived(quote)

			// Write quote to InfluxDB
			writeToInfluxDB(influxDBClient, quote)

			// Acknowledge the received quote
			startTime := time.Now()
			_, err = client.AcknowledgeQuote(context.Background(), &pb.Ack{SymbolId: quote.SymbolId})
			if err != nil {
				log.Printf("Error while acknowledging quote: %v", err)
			} else {
				// Record metrics for acknowledgment
				acknowledgmentCounter.WithLabelValues(quote.SymbolId).Inc()
			}
			// Record duration of quote processing
			quoteProcessingDuration.WithLabelValues(quote.SymbolId).Observe(time.Since(startTime).Seconds())
		}
		log.Println("Stream closed, reconnecting...")
		time.Sleep(2 * time.Second) // Wait before reconnecting
	}
}

func printQuoteReceived(quote *pb.Quote) {
	fmt.Printf("Received Quote: %+v\n", quote)
}
