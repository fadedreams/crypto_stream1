package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/influxdata/influxdb-client-go/v2"
	"github.com/joho/godotenv"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"

	pb "appwg1/grpcgen"
)

func initInfluxDB() influxdb2.Client {
	influxDBURL := os.Getenv("INFLUXDB_URL")
	influxDBToken := os.Getenv("INFLUXDB_TOKEN")
	return influxdb2.NewClient(influxDBURL, influxDBToken)
}

func writeToInfluxDB(client influxdb2.Client, quote *pb.Quote) {
	influxDBOrg := os.Getenv("INFLUXDB_ORG")
	influxDBBucket := os.Getenv("INFLUXDB_BUCKET")
	writeAPI := client.WriteAPI(influxDBOrg, influxDBBucket)
	p := influxdb2.NewPointWithMeasurement("quotes").
		AddTag("symbol", quote.SymbolId).
		AddField("ask_price", quote.AskPrice).
		AddField("ask_size", quote.AskSize).
		SetTime(time.Now())
	writeAPI.WritePoint(p)
	writeAPI.Flush()
}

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
	prometheus.MustRegister(quoteReceivedCounter)
	prometheus.MustRegister(acknowledgmentCounter)
	prometheus.MustRegister(quoteProcessingDuration)
}

func main() {
	err := godotenv.Load()
	if err != nil {
		log.Fatalf("Error loading .env file: %v", err)
	}

	go func() {
		http.Handle("/metrics", promhttp.Handler())
		metricsServerPort := os.Getenv("METRICS_SERVER_PORT")
		log.Printf("Metrics server is running on %s", metricsServerPort)
		log.Fatal(http.ListenAndServe(metricsServerPort, nil))
	}()

	influxDBClient := initInfluxDB()
	defer influxDBClient.Close()

	grpcServerAddress := os.Getenv("GRPC_SERVER_ADDRESS")
	conn, err := grpc.Dial(grpcServerAddress, grpc.WithInsecure())
	if err != nil {
		log.Fatalf("did not connect: %v", err)
	}
	defer conn.Close()

	client := pb.NewCryptoStreamClient(conn)

	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		stream, err := client.StreamQuotes(ctx, &pb.Empty{})
		if err != nil {
			log.Printf("Error while calling StreamQuotes: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}

		for {
			quote, err := stream.Recv()
			if err != nil {
				if err.Error() == "rpc error: code = DeadlineExceeded desc = context deadline exceeded" {
					log.Printf("Timeout while receiving quote, retrying...")
					break
				}
				log.Printf("Error while receiving quote: %v", err)
				break
			}

			quoteReceivedCounter.WithLabelValues(quote.SymbolId).Inc()
			printQuoteReceived(quote)

			writeToInfluxDB(influxDBClient, quote)

			startTime := time.Now()
			_, err = client.AcknowledgeQuote(context.Background(), &pb.Ack{SymbolId: quote.SymbolId})
			if err != nil {
				log.Printf("Error while acknowledging quote: %v", err)
			} else {
				acknowledgmentCounter.WithLabelValues(quote.SymbolId).Inc()
			}
			quoteProcessingDuration.WithLabelValues(quote.SymbolId).Observe(time.Since(startTime).Seconds())
		}
		log.Println("Stream closed, reconnecting...")
		time.Sleep(2 * time.Second)
	}
}

func printQuoteReceived(quote *pb.Quote) {
	fmt.Printf("Received Quote: %+v\n", quote)
}
